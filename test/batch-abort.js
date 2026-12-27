'use strict';

var assert = require('assert');
var domain = require('domain');
var fs = require('fs');
var path = require('path');
var vm = require('vm');
var AsyncLock = require('../');

// A private clock makes timer cancellation and independent budgets observable.
function clockedLock() {
	var now = 0;
	var nextId = 0;
	var timers = {};
	var context = vm.createContext({
		Promise: Promise,
		setTimeout: function (fn, delay) {
			var id = ++nextId;
			timers[id] = { fn: fn, at: now + delay };
			return id;
		},
		clearTimeout: function (id) { delete timers[id]; }
	});
	vm.runInContext(fs.readFileSync(path.join(__dirname, '../lib/index.js'), 'utf8'), context);
	return {
		AsyncLock: context.AsyncLock,
		pending: function () { return Object.keys(timers).length; },
		tick: function (time) {
			var end = now + time;
			while (true) {
				var next = null;
				var ids = Object.keys(timers);
				for (var i = 0; i < ids.length; i++) {
					var id = ids[i];
					if (timers[id].at <= end && (!next || timers[id].at < timers[next].at)) next = id;
				}
				if (!next) break;
				var timer = timers[next];
				delete timers[next];
				now = timer.at;
				timer.fn();
			}
			now = end;
		}
	};
}

function hold(lock, key) {
	var release;
	lock.acquire(key, function (done) { release = done; }, function (err) { assert.ifError(err); });
	return release;
}

function checkError(error, name, message, key) {
	assert(error instanceof AsyncLock[name]);
	assert.strictEqual(error.name, name);
	assert.strictEqual(error.message, message + key);
	assert.strictEqual(error.key, key);
}

var limits = [
	['maxExecutionTime', 'AsyncLockMaxExecutionTimeError', 'Maximum execution time is exceeded '],
	['maxOccupationTime', 'AsyncLockMaxOccupationTimeError', 'Maximum occupation time is exceeded in queue ']
];

function outerTimeout(mode, limit, keys, PromiseImpl) {
	var lock = new AsyncLock({ maxPending: 1, Promise: PromiseImpl });
	var last = keys[keys.length - 1];
	var releaseFirst = hold(lock, 'a');
	var releaseLast = hold(lock, last);
	var options = { timeout: 100 };
	options[limit[0]] = 10;
	Object.freeze(options);
	var runs = 0;
	var settlements = 0;
	var worker = mode === 'callback' ? function (done) {
		runs++;
		done();
	} : function () { runs++; };

	return new Promise(function (resolve, reject) {
		function onError(error) {
			settlements++;
			try {
				checkError(error, limit[1], limit[2], 'a');
				assert.strictEqual(runs, 0);
				keys.slice(0, -1).forEach(function (key) {
					assert.strictEqual(lock.isBusy(key), false, key + ' must already be released');
				});
				assert.strictEqual(lock.isBusy(last), true);
				assert.strictEqual(lock.queues[last].length, 0, 'the pending slot must already be free');
				var replacement = lock.acquire(last, function () { return 'replacement'; });
				assert.strictEqual(lock.queues[last].length, 1);
				// Releasing from the completion callback must never revive the aborted worker.
				releaseLast();
				var recovered = lock.acquire(keys, function () { return 'recovered'; });
				Promise.all([replacement, recovered]).then(resolve, reject);
			} catch (failure) {
				releaseLast();
				reject(failure);
			}
		}
		if (mode === 'callback') {
			lock.acquire(keys, worker, onError, options);
		} else {
			lock.acquire(keys, worker, options).then(function () {
				reject(new Error('The batch must fail before starting its worker'));
			}, onError);
		}
		// Register a's occupation timer before the inner layer starts waiting.
		releaseFirst();
		keys.forEach(function (key) { assert.strictEqual(lock.isBusy(key), true); });
		assert.strictEqual(lock.queues[last].length, 1);
	}).then(function (values) {
		assert.deepStrictEqual(values, ['replacement', 'recovered']);
		assert.strictEqual(runs, 0);
		assert.strictEqual(settlements, 1);
		assert.strictEqual(lock.isBusy(), false);
	});
}

describe('Batch acquisition aborts', function () {
	var previousDomain;
	beforeEach(function () { previousDomain = process.domain; });
	afterEach(function () {
		// Node may leave process.domain undefined after exiting a test domain.
		process.domain = previousDomain;
	});

	['completion', 'maxPending failure', 'timeout abort'].forEach(function (mode) {
		function setup(onNotify) {
			var clock = clockedLock();
			var lock = new clock.AsyncLock();
			var releaseC = mode === 'completion' ? null : hold(lock, 'c');
			var releaseB = mode === 'maxPending failure' ? hold(lock, 'b') : null;
			var options = { timeout: 10, maxOccupationTime: 100 };
			var finish;
			var runs = 0;
			var notifications = 0;
			var error;
			var result;
			lock.acquire(mode === 'completion' ? ['a', 'b'] : ['a', 'b', 'c'], function (done) {
				runs++;
				finish = done;
			}, function (err, value) {
				notifications++;
				error = err;
				result = value;
				onNotify();
			}, options);
			return {
				lock: lock,
				clock: clock,
				release: function () {
					if (mode === 'completion') finish(null, 42);
					else if (mode === 'maxPending failure') {
						// Admit the batch at b, then fail synchronously when it reaches c.
						options.maxPending = 0;
						releaseB();
					} else clock.tick(10);
				},
				verify: function () {
					if (releaseC) releaseC();
					assert.strictEqual(clock.pending(), 0);
					clock.tick(100);
					assert.strictEqual(notifications, 1);
					assert.strictEqual(runs, mode === 'completion' ? 1 : 0);
					if (mode === 'completion') {
						assert.ifError(error);
						assert.strictEqual(result, 42);
					} else {
						var ErrorType = mode === 'maxPending failure' ? clock.AsyncLock.AsyncLockMaxPendingError :
							clock.AsyncLock.AsyncLockTimeoutError;
						assert(error instanceof ErrorType);
						assert.strictEqual(error.key, 'c');
					}
					assert.strictEqual(clock.pending(), 0);
					assert.deepStrictEqual(Object.keys(lock.queues), []);
					assert.strictEqual(lock.isBusy(), false);
				}
			};
		}

		it('reserves every released key before skipQueue submissions on ' + mode, function () {
			var order = [];
			var errors = [];
			function completed(err) { if (err) errors.push(err); }
			var state = setup(function () {
				order.push('callback');
				['P1', 'P2'].forEach(function (name) {
					state.lock.acquire('b', function (done) { order.push(name); done(); }, completed, { skipQueue: true });
				});
				order.push('callback returned');
			});
			['a', 'b'].forEach(function (key) {
				state.lock.acquire(key, function (done) { order.push(key.toUpperCase()); done(); }, completed);
			});
			state.release();
			assert.deepStrictEqual(order, ['callback', 'callback returned', 'A', 'B', 'P2', 'P1']);
			assert.deepStrictEqual(errors, []);
			state.verify();
		});

		it('frees pending capacity on every released key before notification on ' + mode, function () {
			var order = [];
			var errors = [];
			var capacity;
			function completed(err) { if (err) errors.push(err); }
			var state = setup(function () {
				capacity = [state.lock.isBusy('b'), state.lock.queues.b.length];
				state.lock.acquire('b', function (done) { order.push('P'); done(); }, completed, { maxPending: 1 });
				capacity.push(state.lock.queues.b.length);
			});
			['a', 'b'].forEach(function (key) {
				state.lock.acquire(key, function (done) { order.push(key.toUpperCase()); done(); }, completed);
			});
			state.release();
			assert.deepStrictEqual(errors, []);
			assert.deepStrictEqual(capacity, [true, 0, 1]);
			assert.deepStrictEqual(order, ['A', 'B', 'P']);
			state.verify();
		});

		it('frees a later key when its only reserved waiter expires during ' + mode, function () {
			var order = [];
			var errors = [];
			var timeoutError;
			var releaseReacquired;
			var idle;
			function completed(err) { if (err) errors.push(err); }
			var state = setup(function () {
				state.clock.tick(20);
				idle = [state.lock.isBusy('b'), state.lock.queues.b, state.clock.pending()];
				state.lock.acquire('b', function (done) {
					order.push('reacquired');
					releaseReacquired = done;
				}, completed, { maxPending: 0 });
			});
			state.lock.acquire('a', function (done) { order.push('A'); done(); }, completed);
			state.lock.acquire('b', function (done) { order.push('expired'); done(); }, function (err) {
				timeoutError = err;
			}, { timeout: 20 });
			state.release();
			assert(timeoutError instanceof state.clock.AsyncLock.AsyncLockTimeoutError);
			assert.strictEqual(timeoutError.key, 'b');
			assert.deepStrictEqual(idle, [false, undefined, 0]);
			assert.deepStrictEqual(errors, []);
			assert.deepStrictEqual(order, ['reacquired', 'A']);
			assert.strictEqual(state.lock.isBusy('b'), true);
			releaseReacquired();
			state.verify();
		});

		it('hands over a later key when the first of two waiters expires during ' + mode, function () {
			var order = [];
			var errors = [];
			var timeoutError;
			var releaseNext;
			var waiting;
			function completed(err) { if (err) errors.push(err); }
			var state = setup(function () {
				waiting = state.lock.queues.b.length;
				state.clock.tick(20);
				order.push('callback returned');
			});
			state.lock.acquire('a', function (done) { done(); }, completed);
			state.lock.acquire('b', function (done) { order.push('expired'); done(); }, function (err) {
				timeoutError = err;
			}, { timeout: 20 });
			state.lock.acquire('b', function (done) { order.push('B2'); releaseNext = done; }, completed);
			state.release();
			assert.strictEqual(waiting, 1);
			assert(timeoutError instanceof state.clock.AsyncLock.AsyncLockTimeoutError);
			assert.strictEqual(timeoutError.key, 'b');
			assert.deepStrictEqual(order, ['callback returned', 'B2']);
			assert.strictEqual(state.lock.isBusy('b'), true);
			state.lock.acquire('b', function (done) { order.push('after B2'); done(); }, completed);
			assert.deepStrictEqual(order, ['callback returned', 'B2']);
			releaseNext();
			assert.deepStrictEqual(order, ['callback returned', 'B2', 'after B2']);
			assert.deepStrictEqual(errors, []);
			state.verify();
		});

		it('removes an empty released queue when both waiters expire during ' + mode, function () {
			var errors = [];
			var runs = 0;
			var state = setup(function () { state.clock.tick(20); });
			state.lock.acquire('a', function (done) { done(); }, function (err) { assert.ifError(err); });
			[1, 2].forEach(function () {
				state.lock.acquire('b', function (done) { runs++; done(); }, function (err) {
					errors.push(err);
				}, { timeout: 20 });
			});
			state.release();
			assert.strictEqual(runs, 0);
			assert.strictEqual(errors.length, 2);
			errors.forEach(function (err) {
				assert(err instanceof state.clock.AsyncLock.AsyncLockTimeoutError);
				assert.strictEqual(err.key, 'b');
			});
			assert.strictEqual(state.lock.isBusy('b'), false);
			assert.strictEqual(state.lock.queues.b, undefined);
			state.lock.acquire('b', function (done) { runs++; done(); }, function (err) {
				assert.ifError(err);
			}, { maxPending: 0 });
			assert.strictEqual(runs, 1);
			state.verify();
		});

		it('recovers a later reservation invalidated by another batch abort during ' + mode, function () {
			var order = [];
			var error;
			var state = setup(function () {
				state.clock.tick(20);
				order.push('callback returned');
			});
			state.lock.acquire('a', function (done) { order.push('A'); done(); }, function (err) { assert.ifError(err); });
			state.lock.acquire(['outer', 'b'], function (done) { order.push('aborted'); done(); }, function (err) {
				error = err;
			}, { timeout: 20 });
			state.lock.acquire('b', function (done) { order.push('B2'); done(); }, function (err) { assert.ifError(err); });
			state.release();
			assert(error instanceof state.clock.AsyncLock.AsyncLockTimeoutError);
			assert.strictEqual(error.key, 'b');
			assert.deepStrictEqual(order, ['callback returned', 'A', 'B2']);
			assert.strictEqual(state.lock.isBusy('outer'), false);
			state.verify();
		});
	});

	[new Error('first successor failed'), false].forEach(function (firstError, index) {
		it('preserves the first drain error ' + index + ' while handing over every released key', function () {
			var lock = new AsyncLock();
			var finish;
			var order = [];
			var threw = false;
			var caught;
			var notifications = 0;
			lock.acquire(['a', 'b', 'c'], function (done) { finish = done; }, function (err) {
				assert.ifError(err);
				notifications++;
			});
			['a', 'b'].forEach(function (key) {
				lock.acquire(key, function (done) {
					order.push(key);
					throw key === 'a' ? firstError : new Error('second successor failed');
				}, function (err) { throw err; });
			});
			lock.acquire('c', function (done) { order.push('c'); done(); }, function (err) { assert.ifError(err); });
			try { finish(); } catch (err) { threw = true; caught = err; }
			assert.strictEqual(threw, true);
			assert.strictEqual(caught, firstError);
			assert.strictEqual(notifications, 1);
			assert.deepStrictEqual(order, ['a', 'b', 'c']);
			assert.strictEqual(lock.isBusy(), false);
		});
	});

	['single key', 'batch'].forEach(function (mode) {
		['timeout', 'maxOccupationTime'].forEach(function (limit) {
			it('cancels a reserved ' + mode + ' before execution on ' + limit, function () {
				var clock = clockedLock();
				var lock = new clock.AsyncLock();
				var release = hold(lock, 'key');
				var releaseNext;
				var runs = 0;
				var errors = [];
				var order = [];
				var options = {};
				options[limit] = 10;
				lock.acquire('key', function (done) {
					done();
					// Force expiration between reservation and execution without a timer race.
					clock.tick(10);
				}, function (err) { assert.ifError(err); });
				lock.acquire(mode === 'batch' ? ['outer', 'key'] : 'key', function (done) {
					runs++;
					done();
				}, function (err) {
					errors.push(err);
					lock.acquire('key', function (done) {
						order.push('replacement');
						done();
					}, function (err) { assert.ifError(err); });
				}, options);
				lock.acquire('key', function (done) {
					order.push('next');
					releaseNext = done;
				}, function (err) { assert.ifError(err); });
				release();
				assert.strictEqual(runs, 0);
				assert.strictEqual(errors.length, 1);
				var ErrorType = limit === 'timeout' ? clock.AsyncLock.AsyncLockTimeoutError :
					clock.AsyncLock.AsyncLockMaxOccupationTimeError;
				assert(errors[0] instanceof ErrorType);
				assert.deepStrictEqual(order, ['next']);
				assert.strictEqual(lock.isBusy('key'), true);
				assert.strictEqual(lock.isBusy('outer'), false);
				releaseNext();
				assert.deepStrictEqual(order, ['next', 'replacement']);
				assert.strictEqual(lock.isBusy(), false);
				clock.tick(100);
				assert.strictEqual(errors.length, 1);
				assert.strictEqual(runs, 0);
				assert.strictEqual(clock.pending(), 0);
			});
		});
	});

	['promise', 'callback'].forEach(function (mode) {
		limits.forEach(function (limit) {
			[['a', 'b'], ['a', 'b', 'c']].forEach(function (keys) {
				it('cleans up ' + keys.join(',') + ' before reporting outer ' + limit[0] + ' in ' + mode + ' mode', function () {
					return outerTimeout(mode, limit, keys, Promise);
				});
			});
		});

		[
			['maxPending', 0, 'AsyncLockMaxPendingError', 'Too many pending tasks in queue '],
			['timeout', 10, 'AsyncLockTimeoutError', 'async-lock timed out in queue ']
		].forEach(function (limit) {
			it('releases outer locks on inner ' + limit[0] + ' in ' + mode + ' mode', function () {
				var lock = new AsyncLock();
				var release = hold(lock, 'b');
				var runs = 0;
				var settlements = 0;
				var options = {};
				options[limit[0]] = limit[1];
				Object.freeze(options);
				return new Promise(function (resolve, reject) {
					function onError(error) {
						settlements++;
						try {
							checkError(error, limit[2], limit[3], 'b');
							assert.strictEqual(lock.isBusy('a'), false);
							assert.strictEqual(lock.isBusy('c'), false);
							assert.strictEqual(lock.queues.b.length, 0);
							release();
							resolve(lock.acquire(['a', 'b', 'c'], function () { return 42; }));
						} catch (failure) {
							release();
							reject(failure);
						}
					}
					if (mode === 'callback') {
						lock.acquire(['a', 'b', 'c'], function (done) { runs++; done(); }, onError, options);
					} else {
						lock.acquire(['a', 'b', 'c'], function () { runs++; }, options).then(function () {
							reject(new Error('The inner acquisition must fail'));
						}, onError);
						if (limit[0] === 'maxPending') {
							assert.strictEqual(lock.isBusy('a'), false, 'release must not wait for promise handlers');
						}
					}
				}).then(function (value) {
					assert.strictEqual(value, 42);
					assert.strictEqual(runs, 0);
					assert.strictEqual(settlements, 1);
					assert.strictEqual(lock.isBusy(), false);
				});
			});
		});

		it('preserves domain-reentrant batches in ' + mode + ' mode', function () {
			var lock = new AsyncLock({ domainReentrant: true });
			var d = domain.create();
			var release;
			var result;
			var runs = 0;
			d.run(function () {
				release = hold(lock, 'a');
				function work() {
					runs++;
					assert.strictEqual(process.domain, d);
					assert.strictEqual(lock.domains.a, d);
					assert.strictEqual(lock.domains.b, d);
					return 42;
				}
				if (mode === 'callback') {
					result = new Promise(function (resolve, reject) {
						lock.acquire(['a', 'b', 'a'], function (done) { done(null, work()); }, function (err, value) {
							if (err) reject(err);
							else resolve(value);
						});
					});
				} else {
					result = lock.acquire(['a', 'b', 'a'], work);
				}
			});
			return result.then(function (value) {
				assert.strictEqual(value, 42);
				assert.strictEqual(runs, 1);
				assert.strictEqual(lock.isBusy('a'), true);
				assert.strictEqual(lock.domains.a, d);
				assert.strictEqual(lock.isBusy('b'), false);
				release();
				assert.strictEqual(lock.isBusy(), false);
				assert.deepStrictEqual(Object.keys(lock.domains), []);
			});
		});
	});

	[
		['Q', require('q').Promise],
		['Bluebird', require('bluebird')]
	].forEach(function (implementation) {
		limits.forEach(function (limit) {
			it('aborts ' + limit[0] + ' with ' + implementation[0] + ' promises', function () {
				return outerTimeout('promise', limit, ['a', 'b', 'c'], implementation[1]);
			});
		});
	});

	it('does not release an existing domain holder when its reentrant batch aborts', function () {
		var lock = new AsyncLock({ domainReentrant: true });
		var releaseC = hold(lock, 'c');
		var d = domain.create();
		var releaseA;
		var error;
		var runs = 0;
		d.run(function () {
			releaseA = hold(lock, 'a');
			lock.acquire(['a', 'b', 'c'], function (done) { runs++; done(); }, function (err) { error = err; }, { maxPending: 0 });
		});
		checkError(error, 'AsyncLockMaxPendingError', 'Too many pending tasks in queue ', 'c');
		assert.strictEqual(lock.isBusy('a'), true);
		assert.strictEqual(lock.domains.a, d);
		assert.strictEqual(lock.isBusy('b'), false);
		assert.strictEqual(lock.queues.c.length, 0);
		releaseC();
		releaseA();
		assert.strictEqual(runs, 0);
		assert.strictEqual(lock.isBusy(), false);
		assert.deepStrictEqual(Object.keys(lock.domains), []);
	});

	it('synchronously drains a large queue of aborting batches without overflowing the stack', function () {
		var lock = new AsyncLock({ maxPending: Infinity });
		var releaseA = hold(lock, 'a');
		var releaseB = hold(lock, 'b');
		var completed = 0;
		var runs = 0;
		var failures = [];
		var options = { maxPending: 0 };
		function enqueue() {
			lock.acquire(['a', 'b'], function (done) { runs++; done(); }, function (err) {
				completed++;
				if (!(err instanceof AsyncLock.AsyncLockMaxPendingError) || err.key !== 'b') failures.push(err);
			}, options);
		}
		// Admit every batch at a, then enforce the limit when each reaches b.
		options.maxPending = Infinity;
		for (var i = 0; i < 10000; i++) enqueue();
		options.maxPending = 0;
		releaseA();
		assert.strictEqual(completed, 10000);
		assert.deepStrictEqual(failures, []);
		assert.strictEqual(lock.isBusy('a'), false);
		assert.strictEqual(lock.queues.b.length, 0);
		releaseB();
		assert.strictEqual(runs, 0);
		assert.strictEqual(lock.isBusy(), false);
	});

	it('cancels every timer before notifying the caller or handing over either held queue', function () {
		var clock = clockedLock();
		var lock = new clock.AsyncLock();
		var release = hold(lock, 'c');
		var runs = 0;
		var events = [];
		var error;
		function checkCleanup() {
			assert.strictEqual(clock.pending(), 0);
			assert.strictEqual(lock.queues.c.length, 0);
		}
		lock.acquire(['a', 'b', 'c'], function (done) { runs++; done(); }, function (err) {
			checkCleanup();
			error = err;
			events.push('error');
		}, { maxExecutionTime: 10, maxOccupationTime: 30, timeout: 20 });
		['a', 'b'].forEach(function (key) {
			lock.acquire(key, function (done) {
				checkCleanup();
				events.push(key);
				done();
			}, function (err) { assert.ifError(err); });
		});
		assert.strictEqual(clock.pending(), 6);
		clock.tick(10);
		assert(error instanceof clock.AsyncLock.AsyncLockMaxExecutionTimeError);
		assert.strictEqual(error.key, 'a');
		assert.deepStrictEqual(events, ['error', 'a', 'b']);
		release();
		clock.tick(100);
		assert.strictEqual(runs, 0);
		assert.strictEqual(events.length, 3);
		assert.strictEqual(lock.isBusy(), false);
	});

	it('hands over every held queue even when the error callback and a successor throw', function () {
		var clock = clockedLock();
		var lock = new clock.AsyncLock();
		var release = hold(lock, 'c');
		var callbackError = new Error('batch callback failed');
		var successorError = new Error('successor failed');
		var order = [];
		lock.acquire(['a', 'b', 'c'], function (done) { assert.fail('Aborted worker ran'); }, function () {
			throw callbackError;
		}, { maxExecutionTime: 10 });
		lock.acquire('a', function (done) { order.push('a'); throw successorError; }, function (err) { throw err; });
		lock.acquire('b', function (done) { order.push('b'); done(); }, function (err) { assert.ifError(err); });
		assert.throws(function () { clock.tick(10); }, function (err) { return err === callbackError; });
		assert.deepStrictEqual(order, ['a', 'b']);
		assert.strictEqual(lock.queues.c.length, 0);
		release();
		assert.strictEqual(clock.pending(), 0);
		assert.strictEqual(lock.isBusy(), false);
	});

	it('keeps a separate queue timeout budget for each key', function () {
		var clock = clockedLock();
		var lock = new clock.AsyncLock();
		var releaseA = hold(lock, 'a');
		var releaseB = hold(lock, 'b');
		var runs = 0;
		var result;
		lock.acquire(['a', 'b'], function (done) { runs++; done(null, 42); }, function (err, value) {
			assert.ifError(err);
			result = value;
		}, Object.freeze({ timeout: 10 }));
		clock.tick(6);
		releaseA();
		clock.tick(6);
		assert.strictEqual(runs, 0);
		assert.strictEqual(lock.isBusy('a'), true);
		releaseB();
		assert.strictEqual(result, 42);
		assert.strictEqual(runs, 1);
		assert.strictEqual(clock.pending(), 0);
		assert.strictEqual(lock.isBusy(), false);
	});

	limits.forEach(function (limit) {
		var behavior = limit[0] === 'maxOccupationTime' ? 'keeps running batch locks until completion after ' :
			'releases running batch locks and ignores late completion after ';
		it(behavior + limit[0], function () {
			var clock = clockedLock();
			var lock = new clock.AsyncLock();
			var finish;
			var finishA;
			var finishB;
			var settlements = 0;
			var successors = [];
			var error;
			var options = {};
			options[limit[0]] = 10;
			lock.acquire(['a', 'b'], function (done) { finish = done; }, function (err) {
				assert.strictEqual(arguments.length, 2);
				settlements++;
				error = err;
			}, options);
			lock.acquire('a', function (done) { finishA = done; }, function (err) { assert.ifError(err); });
			lock.acquire('b', function (done) { finishB = done; }, function (err) { assert.ifError(err); });
			['a', 'b'].forEach(function (key) {
				lock.acquire(key, function (done) { successors.push(key); done(); }, function (err) { assert.ifError(err); });
			});
			clock.tick(10);
			assert(error instanceof clock.AsyncLock[limit[1]]);
			assert.strictEqual(settlements, 1);
			if (limit[0] === 'maxOccupationTime') {
				assert.strictEqual(finishA, undefined, 'occupation timeout must keep a locked');
				assert.strictEqual(finishB, undefined, 'occupation timeout must keep b locked');
				assert.strictEqual(lock.isBusy('a'), true);
				assert.strictEqual(lock.isBusy('b'), true);
			} else {
				assert.strictEqual(typeof finishA, 'function');
				assert.strictEqual(typeof finishB, 'function');
			}
			finish(null, 'late');
			assert.strictEqual(typeof finishA, 'function');
			assert.strictEqual(typeof finishB, 'function');
			finish(null, 'duplicate');
			assert.deepStrictEqual(successors, []);
			assert.strictEqual(lock.isBusy('a'), true);
			assert.strictEqual(lock.isBusy('b'), true);
			finishA();
			finishB();
			assert.deepStrictEqual(successors, ['a', 'b']);
			assert.strictEqual(settlements, 1);
			assert.strictEqual(clock.pending(), 0);
			assert.strictEqual(lock.isBusy(), false);
		});
	});

	['fulfillment', 'rejection'].forEach(function (outcome) {
		it('keeps every key after occupation timeout until the batch worker promise ' + outcome, function () {
			var clock = clockedLock();
			var lock = new clock.AsyncLock();
			var finish;
			var successors = [];
			var first = lock.acquire(['a', 'b'], function () {
				return new Promise(function (resolve, reject) {
					finish = outcome === 'rejection' ? reject : resolve;
				});
			}, { maxOccupationTime: 10 });
			var next = ['a', 'b'].map(function (key) {
				return lock.acquire(key, function () { successors.push(key); });
			});
			clock.tick(10);
			return first.then(function () {
				assert.fail('The running batch must exceed its occupation limit');
			}, function (error) {
				assert(error instanceof clock.AsyncLock.AsyncLockMaxOccupationTimeError);
				assert.deepStrictEqual(successors, []);
				assert.strictEqual(lock.isBusy('a'), true);
				assert.strictEqual(lock.isBusy('b'), true);
				finish();
				return Promise.all(next);
			}).then(function () {
				assert.deepStrictEqual(successors, ['a', 'b']);
				assert.strictEqual(clock.pending(), 0);
				assert.strictEqual(lock.isBusy(), false);
			});
		});
	});

	it('keeps batch execution timers active after occupation timeout and ignores late completion', function () {
		var clock = clockedLock();
		var lock = new clock.AsyncLock();
		var finish;
		var releases = [];
		var settlements = 0;
		var successors = [];
		lock.acquire(['a', 'b'], function (done) { finish = done; }, function (error) {
			settlements++;
			assert(error instanceof clock.AsyncLock.AsyncLockMaxOccupationTimeError);
		}, { maxOccupationTime: 10, maxExecutionTime: 20 });
		['a', 'b'].forEach(function (key) {
			lock.acquire(key, function (done) { releases.push(done); }, function (error) { assert.ifError(error); });
			lock.acquire(key, function (done) { successors.push(key); done(); }, function (error) { assert.ifError(error); });
		});
		clock.tick(10);
		assert.strictEqual(settlements, 1);
		assert.strictEqual(releases.length, 0);
		assert.strictEqual(clock.pending(), 2, 'both execution timers must remain active');
		clock.tick(10);
		assert.strictEqual(releases.length, 2);
		assert.strictEqual(clock.pending(), 0);
		assert.strictEqual(settlements, 1);
		finish();
		finish();
		assert.deepStrictEqual(successors, []);
		assert.strictEqual(lock.isBusy('a'), true);
		assert.strictEqual(lock.isBusy('b'), true);
		releases.forEach(function (release) { release(); });
		assert.deepStrictEqual(successors, ['a', 'b']);
		assert.strictEqual(settlements, 1);
		assert.strictEqual(lock.isBusy(), false);
	});
});
