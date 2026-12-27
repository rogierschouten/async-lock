/* global self */
(function (root, factory) {
	'use strict';
	if (typeof module === 'object' && module.exports) {
		module.exports = factory();
	} else {
		root.AsyncLock = factory();
	}
}(typeof self !== 'undefined' ? self : this, function () {
'use strict';

function AsyncLockError(message, name) {
	if (!(this instanceof AsyncLockError)) {
		return new AsyncLockError(message, name);
	}
	var err = new Error(message);
	if (typeof Object.setPrototypeOf === 'function') {
		Object.setPrototypeOf(err, Object.getPrototypeOf(this));
	} else {
		err = this;
	}
	Object.defineProperty(err, 'name', {
		value: name || 'AsyncLockError',
		writable: true,
		configurable: true,
		enumerable: false
	});
	Object.defineProperty(err, 'message', {
		value: message,
		writable: true,
		configurable: true,
		enumerable: false
	});
	if (Error.captureStackTrace) {
		Error.captureStackTrace(err, err.constructor);
	} else {
		Object.defineProperty(err, 'stack', {
			value: new Error(message).stack,
			writable: true,
			configurable: true,
			enumerable: false
		});
	}
	return err;
}

AsyncLockError.prototype = Object.create(Error.prototype);
Object.defineProperty(AsyncLockError.prototype, 'constructor', {
	value: AsyncLockError,
	writable: true,
	configurable: true,
	enumerable: false
});

function queueError(name, prefix) {
	var LockError = function (key) {
		if (!(this instanceof LockError)) {
			return new LockError(key);
		}
		var err = AsyncLockError.call(this, prefix + key, name);
		err.key = key;
		return err;
	};
	LockError.prototype = Object.create(AsyncLockError.prototype);
	Object.defineProperty(LockError.prototype, 'constructor', {
		value: LockError,
		writable: true,
		configurable: true,
		enumerable: false
	});
	return LockError;
}

var errors = {
	AsyncLockError: AsyncLockError,
	AsyncLockTimeoutError: queueError('AsyncLockTimeoutError', 'async-lock timed out in queue '),
	AsyncLockMaxOccupationTimeError: queueError('AsyncLockMaxOccupationTimeError', 'Maximum occupation time is exceeded in queue '),
	AsyncLockMaxExecutionTimeError: queueError('AsyncLockMaxExecutionTimeError', 'Maximum execution time is exceeded '),
	AsyncLockMaxPendingError: queueError('AsyncLockMaxPendingError', 'Too many pending tasks in queue ')
};

var AsyncLock = function (opts) {
	opts = opts || {};

	this.Promise = opts.Promise || Promise;

	// format: {key : [fn, fn]}
	// queues[key] = null indicates no job running for key
	this.queues = Object.create(null);
	this._queuesToDrain = [];
	this._draining = false;
	this._drainingKeys = Object.create(null);
	this._drainDepth = 0;

	// lock is reentrant for same domain
	this.domainReentrant = opts.domainReentrant || false;
	if (this.domainReentrant) {
		if (typeof process === 'undefined' || !('domain' in process)) {
			throw new errors.AsyncLockError(
				'Domain-reentrant locks require `process.domain` to exist. Please flip `opts.domainReentrant = false`, ' +
				'use a NodeJS version that still implements Domain, or install a browser polyfill.');
		}
		// domain of current running func {key : fn}
		this.domains = Object.create(null);
	}

	this.timeout = opts.timeout || AsyncLock.DEFAULT_TIMEOUT;
	this.maxOccupationTime = opts.maxOccupationTime || AsyncLock.DEFAULT_MAX_OCCUPATION_TIME;
	this.maxExecutionTime = opts.maxExecutionTime || AsyncLock.DEFAULT_MAX_EXECUTION_TIME;
	if (opts.maxPending === Infinity || (typeof opts.maxPending === 'number' &&
		isFinite(opts.maxPending) && Math.floor(opts.maxPending) === opts.maxPending && opts.maxPending >= 0)) {
		this.maxPending = opts.maxPending;
	} else {
		this.maxPending = AsyncLock.DEFAULT_MAX_PENDING;
	}
};

AsyncLock.DEFAULT_TIMEOUT = 0; //Never
AsyncLock.DEFAULT_MAX_OCCUPATION_TIME = 0; //Never
AsyncLock.DEFAULT_MAX_EXECUTION_TIME = 0; //Never
AsyncLock.DEFAULT_MAX_PENDING = 1000;

var MAX_SYNC_DRAIN_DEPTH = 16;

// Suspend active domains without looping if process.domain was assigned manually.
function exitActiveDomains() {
	var exited = [];
	var recoveredManual = false;
	while (process.domain) {
		var active = process.domain;
		if (typeof active.exit !== 'function') break;
		process.domain = null;
		active.exit();
		if (process.domain !== null) {
			exited.push(active);
			recoveredManual = false;
		} else if (!recoveredManual && typeof active.enter === 'function') {
			// If process.domain was manually overwritten over a real stack, recover the real top once.
			recoveredManual = true;
			active.enter();
			active.exit();
		}
	}
	process.domain = null;
	return exited;
}

// Reserve the successor before user callbacks can add a skipQueue waiter.
function reserve(self, key, queue) {
	if (!queue || queue !== self.queues[key] || queue.length === 0 || queue.pending || queue.batchRelease) return null;
	var task = queue.shift()();
	queue.pending = task;
	return task;
}

// Independent keys may drain synchronously, but never consume an outer loop's work.
// Same-key releases return to their owning loop; deep cross-key chains iterate.
function drain(self, key, queue, task, owner) {
	var entry = { key: key, queue: queue, task: task };
	var active = self._drainingKeys[key];
	owner = (active && active.queue === queue ? active.entries : null) || owner;
	if (owner || self._drainDepth >= MAX_SYNC_DRAIN_DEPTH) {
		(owner || self._queuesToDrain).push(entry);
		return;
	}

	var previous = self._queuesToDrain;
	var entries = self._draining ? [] : previous;
	entries.push(entry);
	self._queuesToDrain = entries;
	self._drainDepth++;
	self._draining = true;
	var drainError;
	var hasDrainError = false;
	try {
		var i = 0;
		while (i < entries.length) {
			entry = entries[i];
			entries[i++] = null;
			// Drop consumed closures immediately and bound the consumed prefix.
			if (i === entries.length) {
				entries.length = 0;
				i = 0;
			} else if (i >= 1024) {
				entries.splice(0, i);
				i = 0;
			}
			queue = entry.queue;
			if (queue !== self.queues[entry.key] || queue.pending !== entry.task) continue;
			queue.pending = null;
			var previousKeyOwner = self._drainingKeys[entry.key];
			self._drainingKeys[entry.key] = { queue: queue, entries: entries };
			try {
				entry.task();
			} catch (err) {
				if (!hasDrainError) {
					drainError = err;
					hasDrainError = true;
				}
				// A throw is not a release. Only cleanup/complete can enqueue more work.
			} finally {
				if (previousKeyOwner) self._drainingKeys[entry.key] = previousKeyOwner;
				else delete self._drainingKeys[entry.key];
			}
		}
	} finally {
		entries.length = 0;
		self._queuesToDrain = previous;
		self._drainDepth--;
		self._draining = self._drainDepth > 0;
	}
	if (hasDrainError) throw drainError;
}

// Batch bookkeeping and its rejection channel stay separate from the public signature.
function acquire(self, key, fn, cb, opts, batch, internal) {
	var callerDomain = self.domainReentrant ? process.domain || null : null;
	if (typeof (fn) !== 'function') {
		throw new errors.AsyncLockError('You must pass a function to execute');
	}

	// faux-deferred promise using new Promise() (as Promise.defer is deprecated)
	var deferredResolve = null;
	var deferredReject = null;
	var deferred = null;

	if (typeof (cb) !== 'function') {
		opts = cb;
		cb = null;

		// will return a promise
		deferred = new self.Promise(function(resolve, reject) {
			deferredResolve = resolve;
			deferredReject = reject;
		});
	}

	opts = opts || {};

	var resolved = false;
	var timer = null;
	var occupationTimer = null;
	var executionTimer = null;
	var holdingLock = false;
	var released = false;
	var queuedTask = null;
	var reserved = false;

	var cleanup = function (locked) {
		// A cancelled reservation must release its slot and invalidate its drain entry.
		if (reserved) {
			reserved = false;
			locked = true;
			self.queues[key].pending = null;
		}
		if (locked) {
			released = true;
			holdingLock = false;
		}
		else if (queuedTask && self.queues[key]) {
			var index = self.queues[key].indexOf(queuedTask);
			if (index !== -1) self.queues[key].splice(index, 1);
			queuedTask = null;
		}

		if (timer) {
			clearTimeout(timer);
			timer = null;
		}

		if (occupationTimer) {
			clearTimeout(occupationTimer);
			occupationTimer = null;
		}

		if (executionTimer) {
			clearTimeout(executionTimer);
			executionTimer = null;
		}

		if (locked) {
			if (!!self.queues[key] && self.queues[key].length === 0) {
				delete self.queues[key];
			}
			if (self.domainReentrant) {
				delete self.domains[key];
			}
		}

		return locked ? self.queues[key] : null;
	};

	var complete = function (queue, err, ret, rejected) {
		var next = reserve(self, key, queue);
		var callbackThrew = false;
		try {
			if (!resolved) {
				resolved = true;
				if (!deferred) {
					if (typeof (cb) === 'function') {
						if (internal) cb(err, ret, rejected);
						else cb(err, ret);
					}
				}
				else {
					//promise mode
					if (err || rejected) {
						deferredReject(err);
					}
					else {
						deferredResolve(ret);
					}
				}
			}
		}
		catch (cbErr) {
			callbackThrew = true;
			throw cbErr;
		}
		finally {
			try {
				// A nested release must not run this successor before its callback exits.
				if (next && queue === self.queues[key] && queue.pending === next) {
					drain(self, key, queue, next, batch && batch.drainQueue);
				}
			} catch (drainErr) {
				if (!callbackThrew) throw drainErr;
			}
		}
	};

	var done = function (locked, err, ret, rejected) {
		// Settle all batch layers iteratively, including failures before the worker starts.
		if (batch) return batch.finish(err, ret, rejected);
		// A timed-out holder may still finish later; it must not release its successor.
		if (locked && released) return;
		// Occupation timeout only notifies a running holder. Keep its execution timer.
		if (!locked && holdingLock) return complete(null, err, ret, rejected);
		complete(cleanup(locked), err, ret, rejected);
	};

	if (batch) {
		batch.handles.push(function () {
			var queue = cleanup(holdingLock);
			resolved = true;
			return released ? { key: key, queue: queue } : null;
		});
	}

	var exec = function (locked) {
		queuedTask = null;
		reserved = false;
		holdingLock = locked;
		if (resolved || (batch && batch.aborted)) { // may be due to a timeout
			return done(locked);
		}

		if (timer) {
			clearTimeout(timer);
			timer = null;
		}

		if (self.domainReentrant && locked) {
			if (callerDomain) self.domains[key] = callerDomain;
			else delete self.domains[key];
		}

		var maxExecutionTime = opts.maxExecutionTime === 0 ? 0 : (opts.maxExecutionTime || self.maxExecutionTime);
		if (maxExecutionTime) {
			executionTimer = setTimeout(function () {
				if (!!self.queues[key]) {
					done(locked, new errors.AsyncLockMaxExecutionTimeError(key));
				}
			}, maxExecutionTime);
		}

		// Callback mode
		if (fn.length === 1) {
			var called = false;
			var callback = function (err, ret, rejected) {
				if (!called) {
					called = true;
					done(locked, err, ret, rejected);
				}
			};
			try {
				fn(internal ? callback : function (err, ret) {
					callback(err, ret);
				});
			} catch (err) {
				// catching error thrown in user function fn
				if (!called) {
					called = true;
					done(locked, err, undefined, true);
				}
			}
		}
		else {
			// Promise mode
			self._promiseTry(function () {
				return fn();
			})
			.then(function(ret){
				done(locked, undefined, ret);
			}, function(error){
				done(locked, error, undefined, true);
			});
		}
	};

	if (self.domainReentrant) {
		var runExec = exec;
		exec = function (locked) {
			var previousDomain = process.domain;
			var exitedDomains = exitActiveDomains();
			try {
				if (callerDomain) callerDomain.enter();
				return runExec(locked);
			} finally {
				exitActiveDomains();
				for (var i = exitedDomains.length - 1; i >= 0; i--) exitedDomains[i].enter();
				process.domain = previousDomain;
			}
		};
	}

	var maxPending = opts.maxPending === 0 ? 0 : (opts.maxPending || self.maxPending);

	if (!self.queues[key]) {
		self.queues[key] = [];
		exec(true);
	}
	else if (self.domainReentrant && !!callerDomain && callerDomain === self.domains[key]) {
		// If code is in the same domain of current running task, run it directly
		// Since lock is re-enterable
		exec(false);
	}
	else if (self.queues[key].length >= maxPending) {
		done(false, new errors.AsyncLockMaxPendingError(key));
	}
	else {
		var taskFn = function () {
			// Dequeue now; the drain loop invokes the worker after completion callbacks.
			queuedTask = null;
			reserved = true;
			return function () {
				// Every key released by this batch belongs to its active handover chain.
				if (batch) batch.drainQueue = self._queuesToDrain;
				try {
					exec(true);
				} finally {
					if (batch) batch.drainQueue = null;
				}
			};
		};
		queuedTask = taskFn;
		if (opts.skipQueue) {
			self.queues[key].unshift(taskFn);
		} else {
			self.queues[key].push(taskFn);
		}

		var timeout = opts.timeout === 0 ? 0 : (opts.timeout || self.timeout);
		if (timeout) {
			timer = setTimeout(function () {
				timer = null;
				done(false, new errors.AsyncLockTimeoutError(key));
			}, timeout);
		}
	}

	var maxOccupationTime = opts.maxOccupationTime === 0 ? 0 : (opts.maxOccupationTime || self.maxOccupationTime);
		if (maxOccupationTime && !resolved) {
			occupationTimer = setTimeout(function () {
				occupationTimer = null;
				if (!!self.queues[key]) {
					// A started batch keeps every lock until completion or execution timeout.
					if (batch && batch.started) {
						batch.notify(new errors.AsyncLockMaxOccupationTimeError(key));
					} else {
						done(false, new errors.AsyncLockMaxOccupationTimeError(key));
					}
				}
			}, maxOccupationTime);
		}

	if (deferred) {
		return deferred;
	}
}

/**
 * Acquire Locks
 *
 * @param {String|Array} key 	resource key or keys to lock
 * @param {function} fn 	async function
 * @param {function} cb 	callback function, otherwise will return a promise
 * @param {Object} opts 	options
 */
AsyncLock.prototype.acquire = function (key, fn, cb, opts) {
	if (Array.isArray(key)) {
		return this._acquireBatch(key, fn, cb, opts);
	}
	return acquire(this, key, fn, cb, opts);
};

// Acquire in input order, pausing the loop whenever the next key is busy.
AsyncLock.prototype._acquireBatch = function (keys, fn, cb, opts) {
	if (typeof (fn) !== 'function') {
		throw new errors.AsyncLockError('You must pass a function to execute');
	}

	var seen = Object.create(null);
	keys = keys.filter(function (key) {
		if (seen[key]) {
			return false;
		}
		seen[key] = true;
		return true;
	});

	if (typeof (cb) !== 'function') {
		opts = cb;
		cb = null;
	}

	var self = this;
	var batch = { started: false, aborted: false, finished: false, handles: [] };
	batch.finish = function (err, ret, rejected) {
		if (batch.finished) return;
		batch.finished = true;
		batch.aborted = !batch.started;
		// Clean up every layer before reserving any released key's successor.
		var releases = [];
		batch.handles.forEach(function (cleanup) {
			var release = cleanup();
			if (release) releases.push(release);
		});
		batch.handles = [];
		// All reservations must precede the single public notification.
		releases.forEach(function (release) {
			release.next = reserve(self, release.key, release.queue);
			// Keep cancelled reservations under this batch's handover until notification exits.
			if (release.queue && !release.queue.batchRelease) release.queue.batchRelease = release;
		});
		var callbackThrew = false;
		try {
			batch.notify(err, ret, rejected);
		} catch (cbErr) {
			callbackThrew = true;
			throw cbErr;
		} finally {
			var drainError;
			var hasDrainError = false;
			releases.forEach(function (release) {
				var key = release.key;
				var queue = release.queue;
				var next = release.next;
				try {
					if (queue && queue === self.queues[key] && queue.batchRelease === release) {
						queue.batchRelease = null;
						if (next && queue.pending === next) {
							drain(self, key, queue, next, batch.drainQueue);
						} else if (!queue.pending) {
							// Expiration or another batch's abort may invalidate the reservation.
							if (queue.length > 0) {
								next = reserve(self, key, queue);
								drain(self, key, queue, next, batch.drainQueue);
							} else {
								delete self.queues[key];
							}
						}
					}
				} catch (error) {
					// Keep handing over the other keys, preserving the first drain error.
					if (!hasDrainError) {
						drainError = error;
						hasDrainError = true;
					}
				}
			});
			if (!callbackThrew && hasDrainError) throw drainError;
		}
	};

	var start = fn;
	if (keys.length > 0) {
		start = fn.length === 1 ? function (done) {
			if (batch.aborted) return;
			batch.started = true;
			// User callbacks retain their two-argument error-first contract.
			return fn(function (err, ret) { done(err, ret); });
		} : function () {
			if (batch.aborted) return;
			batch.started = true;
			return fn();
		};
	}

	var fnx = fn;
	if (keys.length > 0) {
		fnx = function (done) {
			var notified = false;
			// Caller notification can precede release, and any key's timer may notify.
			batch.notify = function (err, ret, rejected) {
				if (notified) return;
				notified = true;
				if (cb) done(err, ret);
				else done(err, ret, rejected);
			};
			var index = 0;
			var acquiring = false;
			var ready = true;
			var ignore = function () {};
			var next;
			var acquired = function (release) {
				ready = true;
				if (!acquiring) next();
			};
			next = function () {
				acquiring = true;
				try {
					while (ready && index < keys.length && !batch.aborted) {
						ready = false;
						var current = index++;
						acquire(self, keys[current], index === keys.length ? start : acquired,
							current === 0 ? batch.notify : ignore, opts, batch, !cb);
					}
				} finally {
					acquiring = false;
				}
			};
			next();
		};
	}

	if (typeof (cb) === 'function') {
		if (keys.length > 0) {
			fnx(cb);
		}
		else if (fn.length === 1) {
			var called = false;
			var callbackThrew = false;
			var done = function (err, ret) {
				if (!called) {
					called = true;
					try {
						cb(err, ret);
					} catch (cbErr) {
						callbackThrew = true;
						throw cbErr;
					}
				}
			};
			try {
				fn(done);
			} catch (err) {
				// Completion errors must escape instead of being treated as worker failures.
				if (callbackThrew) throw err;
				done(err);
			}
		}
		else {
			self._promiseTry(fn).then(function (ret) {
				cb(undefined, ret);
			}, cb);
		}
	}
	else {
		return new this.Promise(function (resolve, reject) {
			// check for promise mode in case keys is empty array
			if (fnx.length === 1) {
				var settle = function (err, ret, rejected) {
					if (err || rejected) {
						reject(err);
					}
					else {
						resolve(ret);
					}
				};
				if (keys.length > 0) fnx(settle);
				else fnx(function (err, ret) { settle(err, ret); });
			} else {
				resolve(fnx());
			}
		});
	}
};

/*
 *	Whether there is any running or pending asyncFunc
 *
 *	@param {String} key
 */
AsyncLock.prototype.isBusy = function (key) {
	if (typeof key === 'undefined') {
		return Object.keys(this.queues).length > 0;
	}
	else {
		return !!this.queues[key];
	}
};

/**
 * Promise.try() implementation to become independent of Q-specific methods
 */
AsyncLock.prototype._promiseTry = function(fn) {
	try {
		return this.Promise.resolve(fn());
	} catch (e) {
		return this.Promise.reject(e);
	}
};

Object.keys(errors).forEach(function (name) {
	AsyncLock[name] = errors[name];
});

return AsyncLock;
}));
