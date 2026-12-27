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
	Object.defineProperty(this, 'name', {
		value: name || 'AsyncLockError',
		writable: true,
		configurable: true,
		enumerable: false
	});
	Object.defineProperty(this, 'message', {
		value: message,
		writable: true,
		configurable: true,
		enumerable: false
	});
	if (Error.captureStackTrace) {
		Error.captureStackTrace(this, this.constructor);
	} else {
		this.stack = new Error(message).stack;
	}
}

AsyncLockError.prototype = Object.create(Error.prototype);
AsyncLockError.prototype.constructor = AsyncLockError;

function queueError(name, prefix) {
	var LockError = function (key) {
		AsyncLockError.call(this, prefix + key, name);
		this.key = key;
	};
	LockError.prototype = Object.create(AsyncLockError.prototype);
	LockError.prototype.constructor = LockError;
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

	// lock is reentrant for same domain
	this.domainReentrant = opts.domainReentrant || false;
	if (this.domainReentrant) {
		if (typeof process === 'undefined' || typeof process.domain === 'undefined') {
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

// Batch bookkeeping and its rejection channel stay separate from the public signature.
function acquire(self, key, fn, cb, opts, batch, internal) {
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

	var cleanup = function (locked) {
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
			// Only advance this holder's queue, draining synchronous completions without recursion.
			if (queue && queue === self.queues[key] && queue.length > 0 && !queue.running) {
				queue.running = true;
				var drainError;
				var hasDrainError = false;
				try {
					var completed = true;
					while (queue === self.queues[key] && queue.length > 0 && completed) {
						try {
							completed = queue.shift()();
						} catch (drainErr) {
							if (!hasDrainError) {
								drainError = drainErr;
								hasDrainError = true;
							}
							completed = true;
						}
					}
				} finally {
					queue.running = false;
				}
				if (hasDrainError && !callbackThrew) {
					throw drainError;
				}
			}
		}
	};

	var done = function (locked, err, ret, rejected) {
		// Abort before any settlement or queue handover can start more batch work.
		if (batch && !batch.started && !batch.aborted && (err || rejected)) {
			return batch.abort(err, ret, rejected);
		}
		// A timed-out holder may still finish later; it must not release its successor.
		if (locked && released) return;
		complete(cleanup(locked), err, ret, rejected);
	};

	if (batch) {
		batch.handles.push(function (err, ret, rejected) {
			var queue = cleanup(holdingLock);
			return function () { complete(queue, err, ret, rejected); };
		});
	}

	var exec = function (locked) {
		queuedTask = null;
		holdingLock = locked;
		if (resolved || (batch && batch.aborted)) { // may be due to a timeout
			return done(locked);
		}

		if (timer) {
			clearTimeout(timer);
			timer = null;
		}

		if (self.domainReentrant && locked) {
			self.domains[key] = process.domain;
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

	if (self.domainReentrant && !!process.domain) {
		exec = process.domain.bind(exec);
	}

	var maxPending = opts.maxPending === 0 ? 0 : (opts.maxPending || self.maxPending);

	if (!self.queues[key]) {
		self.queues[key] = [];
		exec(true);
	}
	else if (self.domainReentrant && !!process.domain && process.domain === self.domains[key]) {
		// If code is in the same domain of current running task, run it directly
		// Since lock is re-enterable
		exec(false);
	}
	else if (self.queues[key].length >= maxPending) {
		done(false, new errors.AsyncLockMaxPendingError(key));
	}
	else {
		var taskFn = function () {
			exec(true);
			return released;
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
				if (!!self.queues[key]) {
					done(holdingLock, new errors.AsyncLockMaxOccupationTimeError(key));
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

/*
 * Below is how this function works:
 *
 * Equivalent code:
 * self.acquire(key1, function(cb){
 *     self.acquire(key2, function(cb){
 *         self.acquire(key3, fn, cb);
 *     }, cb);
 * }, cb);
 *
 * Equivalent code:
 * var fn3 = getFn(key3, fn);
 * var fn2 = getFn(key2, fn3);
 * var fn1 = getFn(key1, fn2);
 * fn1(cb);
 */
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
	var batch = { started: false, aborted: false, handles: [] };
	batch.abort = function (err, ret, rejected) {
		batch.aborted = true;
		// Remove every waiter and release every holder before invoking any user code.
		var completions = batch.handles.map(function (cancel) {
			return cancel(err, ret, rejected);
		});
		batch.handles = [];
		var completionError;
		var hasCompletionError = false;
		completions.forEach(function (complete) {
			try {
				complete();
			} catch (error) {
				// A throwing callback or successor must not strand another key's queue.
				if (!hasCompletionError) {
					completionError = error;
					hasCompletionError = true;
				}
			}
		});
		if (hasCompletionError) throw completionError;
	};

	var start = fn;
	if (keys.length > 0) {
		start = fn.length === 1 ? function (done) {
			if (batch.aborted) return;
			batch.started = true;
			batch.handles = [];
			// User callbacks retain their two-argument error-first contract.
			return fn(function (err, ret) { done(err, ret); });
		} : function () {
			if (batch.aborted) return;
			batch.started = true;
			batch.handles = [];
			return fn();
		};
	}

	var getFn = function (key, fn) {
		return function (done) {
			if (batch.aborted) return;
			// Release each layer synchronously; only the public boundary adopts ret.
			acquire(self, key, fn, done, opts, batch, !cb);
		};
	};

	var fnx = keys.reduceRight(function (prev, key) {
		return getFn(key, prev);
	}, start);

	if (typeof (cb) === 'function') {
		if (keys.length > 0) {
			fnx(cb);
		}
		else if (fn.length === 1) {
			var called = false;
			var done = function (err, ret) {
				if (!called) {
					called = true;
					cb(err, ret);
				}
			};
			try {
				fn(done);
			} catch (err) {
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
