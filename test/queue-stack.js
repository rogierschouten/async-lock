'use strict';

var assert = require('assert');
var AsyncLock = require('../');

describe('Synchronous queue handover', function () {

	['before done', 'after done'].forEach(function (timing) {
		it('synchronously drains B inside an A worker ' + timing + ' before reacquiring B', function () {
			var lock = new AsyncLock();
			var releaseA;
			var releaseB;
			var order = [];
			var errors = [];
			function completed(err) { if (err) errors.push(err); }
			lock.acquire('A', function (done) { releaseA = done; }, completed);
			lock.acquire('B', function (done) { releaseB = done; }, completed);
			lock.acquire('A', function (done) {
				order.push('A1 starts');
				if (timing === 'after done') done();
				releaseB();
				order.push('release B returns');
				lock.acquire('B', function (done) {
					order.push('B reacquired');
					done();
				}, completed, { maxPending: 0 });
				if (timing === 'before done') done();
				order.push('A1 ends');
			}, completed);
			lock.acquire('A', function (done) { order.push('A2'); done(); }, completed);
			lock.acquire('B', function (done) { done(); }, function (err) {
				completed(err);
				order.push('B1 completed');
			});

			releaseA();
			assert.deepStrictEqual(order, [
				'A1 starts', 'B1 completed', 'release B returns', 'B reacquired', 'A1 ends', 'A2'
			]);
			assert.deepStrictEqual(errors, []);
			assert.strictEqual(Object.keys(lock.queues).length, 0);
			assert.strictEqual(lock.isBusy(), false);
			assert.deepStrictEqual(lock._queuesToDrain, []);
			assert.strictEqual(lock._draining, false);
		});

		it('keeps nested B and outer A successor errors separate ' + timing, function () {
			var lock = new AsyncLock();
			var releaseA;
			var releaseB;
			var caughtA;
			var caughtB;
			var errorA = new Error('A successor failed');
			var errorB = new Error('B successor failed');
			var order = [];
			var errors = [];
			function completed(err) { if (err) errors.push(err); }
			lock.acquire('A', function (done) { releaseA = done; }, completed);
			lock.acquire('B', function (done) { releaseB = done; }, completed);
			lock.acquire('A', function (done) {
				order.push('A1 starts');
				if (timing === 'after done') done();
				try { releaseB(); } catch (err) { caughtB = err; order.push('B error caught'); }
				lock.acquire('B', function (done) {
					order.push('B reacquired');
					done();
				}, completed, { maxPending: 0 });
				if (timing === 'before done') done();
				order.push('A1 ends');
			}, completed);
			lock.acquire('A', function (done) { order.push('A2'); throw errorA; }, function (err) { throw err; });
			lock.acquire('B', function (done) { order.push('B1'); throw errorB; }, function (err) { throw err; });

			try { releaseA(); } catch (err) { caughtA = err; }
			assert.strictEqual(caughtB, errorB);
			assert.strictEqual(caughtA, errorA);
			assert.deepStrictEqual(order, ['A1 starts', 'B1', 'B error caught', 'B reacquired', 'A1 ends', 'A2']);
			assert.deepStrictEqual(errors, []);
			assert.strictEqual(Object.keys(lock.queues).length, 0);
			assert.strictEqual(lock.isBusy(), false);
			assert.deepStrictEqual(lock._queuesToDrain, []);
			assert.strictEqual(lock._draining, false);
		});
	});

	it('returns an outer key release inside B to the outer drain loop', function () {
		var lock = new AsyncLock();
		var releaseA;
		var releaseA1;
		var releaseB;
		var caughtA;
		var caughtB;
		var expected = new Error('A successor failed');
		var order = [];
		function completed(err) { assert.ifError(err); }
		lock.acquire('A', function (done) { releaseA = done; }, completed);
		lock.acquire('B', function (done) { releaseB = done; }, completed);
		lock.acquire('A', function (done) {
			releaseA1 = done;
			order.push('A1 starts');
			try { releaseB(); } catch (err) { caughtB = err; }
			order.push('A1 ends');
		}, completed);
		lock.acquire('A', function (done) { order.push('A2'); throw expected; }, function (err) { throw err; });
		lock.acquire('B', function (done) {
			order.push('B1 starts');
			releaseA1();
			order.push('B1 ends');
			done();
		}, completed);

		try { releaseA(); } catch (err) { caughtA = err; }
		assert.strictEqual(caughtA, expected);
		assert.strictEqual(caughtB, undefined);
		assert.deepStrictEqual(order, ['A1 starts', 'B1 starts', 'B1 ends', 'A1 ends', 'A2']);
		assert.strictEqual(lock.isBusy(), false);
		assert.deepStrictEqual(lock._queuesToDrain, []);
		assert.strictEqual(lock._draining, false);
	});

	it('drains a newly created same-key queue synchronously inside a completion callback', function () {
		var lock = new AsyncLock();
		var releaseA;
		var finishBatch;
		var order = [];
		var errors = [];
		function completed(err) { if (err) errors.push(err); }

		lock.acquire('a', function (done) { releaseA = done; }, completed);
		lock.acquire('a', function (done) {
			done();
		}, function (err) {
			completed(err);
			lock.acquire(['a', 'b'], function (done) { finishBatch = done; }, completed);
			lock.acquire('a', function (done) { order.push('a'); done(); }, completed);
			lock.acquire('b', function (done) { order.push('b'); done(); }, completed);
			finishBatch();
			order.push('finish returned');
			lock.acquire('a', function (done) {
				order.push('reacquired a');
				done();
			}, completed, { maxPending: 0 });
		});

		releaseA();
		assert.deepStrictEqual(order, ['a', 'b', 'finish returned', 'reacquired a']);
		assert.deepStrictEqual(errors, []);
		assert.strictEqual(lock.isBusy(), false);
		assert.deepStrictEqual(lock._queuesToDrain, []);
		assert.strictEqual(lock._draining, false);
	});

	['after done', 'completion callback', 'before release'].forEach(function (submission) {
		it('preserves skipQueue order when submitted ' + submission, function () {
			var lock = new AsyncLock();
			var releaseA;
			var releaseC;
			var order = [];
			var errors = [];
			var active = 1;
			var maxActive = active;
			function completed(err) { if (err) errors.push(err); }
			function enter(name) {
				order.push(name);
				active++;
				maxActive = Math.max(maxActive, active);
			}
			function priority() {
				lock.acquire('key', function (done) {
					enter('priority');
					active--;
					done();
				}, completed, { skipQueue: true });
			}
			lock.acquire('key', function (done) { releaseA = done; }, completed);
			lock.acquire('key', function (done) {
				enter('B');
				active--;
				done();
				if (submission === 'after done') priority();
			}, function (err) {
				completed(err);
				if (submission === 'completion callback') priority();
			});
			lock.acquire('key', function (done) {
				enter('C');
				releaseC = function () { active--; done(); };
			}, completed);
			if (submission === 'before release') priority();
			active--;
			releaseA();
			var expected = submission === 'before release' ? ['priority', 'B', 'C'] : ['B', 'C'];
			assert.deepStrictEqual(order, expected);
			assert.strictEqual(active, 1);
			assert.strictEqual(lock.isBusy('key'), true);
			releaseC();
			if (submission !== 'before release') expected.push('priority');
			assert.deepStrictEqual(order, expected);
			assert.deepStrictEqual(errors, []);
			assert.strictEqual(maxActive, 1);
			assert.strictEqual(active, 0);
			assert.strictEqual(lock.isBusy(), false);
		});
	});

	it('frees pending capacity on handover while keeping the reserved key busy', function () {
		var lock = new AsyncLock();
		var releaseA;
		var releaseC;
		var order = [];
		var errors = [];
		var rejected = [];
		function completed(err) { if (err) errors.push(err); }
		function rejectWaiter(limit) {
			lock.acquire('key', function (done) {
				order.push('unexpected');
				done();
			}, function (err) { rejected.push(err); }, { maxPending: limit });
		}
		lock.acquire('key', function (done) { releaseA = done; }, completed);
		lock.acquire('key', function (done) {
			order.push('B');
			done();
			rejectWaiter(0);
			lock.acquire('key', function (done) {
				order.push('priority');
				done();
			}, completed, { skipQueue: true, maxPending: 1 });
			rejectWaiter(1);
		}, completed);
		lock.acquire('key', function (done) {
			order.push('C');
			releaseC = done;
		}, completed);
		releaseA();
		assert.deepStrictEqual(order, ['B', 'C']);
		assert.deepStrictEqual(errors, []);
		assert.strictEqual(rejected.length, 2);
		rejected.forEach(function (err) { assert(err instanceof AsyncLock.AsyncLockMaxPendingError); });
		releaseC();
		assert.deepStrictEqual(order, ['B', 'C', 'priority']);
		assert.deepStrictEqual(errors, []);
		assert.strictEqual(lock.isBusy(), false);
	});

	it('completes a large callback queue in order without exhausting the stack', function () {
		var lock = new AsyncLock({maxPending: Infinity});
		var release;
		var actual = [];
		var expected = [];
		lock.acquire('key', function (cb) { release = cb; }, function (err) { assert.ifError(err); });

		function enqueue(value) {
			expected.push(value);
			lock.acquire('key', function (cb) {
				cb(null, value);
			}, function (err, result) {
				actual.push(err || result);
			});
		}

		for (var i = 0; i < 10000; i++) enqueue(i);
		release();

		assert.strictEqual(actual.length, expected.length);
		assert.deepStrictEqual(actual, expected);
		assert.strictEqual(lock.isBusy(), false);
	});

	it('bounds drain storage during 30000 synchronous handovers with maxPending 1', function () {
		var lock = new AsyncLock({ maxPending: 1 });
		var release;
		var runs = 0;
		var notifications = 0;
		var peakLength = 0;
		var peakRetained = 0;
		var errors = [];
		function sample() {
			peakLength = Math.max(peakLength, lock._queuesToDrain.length);
			var retained = 0;
			lock._queuesToDrain.forEach(function (entry) { if (entry !== null) retained++; });
			peakRetained = Math.max(peakRetained, retained);
		}
		function enqueue() {
			lock.acquire('key', function (done) {
				runs++;
				sample();
				if (runs < 30000) enqueue();
				done();
				sample();
			}, function (err) {
				if (err) errors.push(err);
				notifications++;
			});
		}
		lock.acquire('key', function (done) { release = done; }, function (err) { assert.ifError(err); });
		enqueue();
		release();
		assert.strictEqual(runs, 30000);
		assert.strictEqual(notifications, 30000);
		assert.deepStrictEqual(errors, []);
		assert(peakLength <= 1024, 'peak drain length: ' + peakLength);
		assert(peakRetained <= 1, 'peak retained entries: ' + peakRetained);
		assert.deepStrictEqual(lock._queuesToDrain, []);
		assert.strictEqual(lock._draining, false);
		assert.strictEqual(Object.keys(lock.queues).length, 0);
		assert.strictEqual(lock.isBusy(), false);
	});

	it('pauses at an asynchronous holder and resumes the remaining queue', function () {
		var lock = new AsyncLock({maxPending: Infinity});
		var release;
		var releaseMiddle;
		var order = [];
		var completed = 0;
		var errors = [];
		lock.acquire('key', function (cb) { release = cb; }, function (err) { assert.ifError(err); });

		function enqueue(value) {
			lock.acquire('key', function (cb) {
				order.push(value);
				cb();
			}, function (err) {
				if (err) errors.push(err);
				completed++;
			});
		}

		var i;
		for (i = 0; i < 5000; i++) enqueue(i);
		lock.acquire('key', function (cb) {
			order.push('middle');
			releaseMiddle = cb;
		}, function (err) { assert.ifError(err); });
		for (i = 5000; i < 10000; i++) enqueue(i);
		lock.acquire('key', function (cb) {
			order.push('priority');
			cb();
		}, function (err) { assert.ifError(err); }, {skipQueue: true});

		release();
		assert.strictEqual(completed, 5000);
		assert.strictEqual(order[0], 'priority');
		assert.strictEqual(order[5001], 'middle');
		assert.strictEqual(lock.isBusy('key'), true);

		var unrelated = false;
		lock.acquire('other', function (cb) {
			unrelated = true;
			cb();
		}, function (err) { assert.ifError(err); });
		assert.strictEqual(unrelated, true);
		assert.strictEqual(completed, 5000);

		releaseMiddle();
		assert.strictEqual(completed, 10000);
		assert.deepStrictEqual(errors, []);
		assert.strictEqual(order.length, 10002);
		assert.strictEqual(order[5002], 5000);
		assert.strictEqual(order[10001], 9999);
		assert.strictEqual(lock.isBusy(), false);
	});

	it('continues draining queued tasks when a queued completion callback throws', function () {
		var lock = new AsyncLock();
		var releaseFirst;
		var releaseThird;
		var workerError = new Error('queued worker failed');
		var order = [];

		lock.acquire('key', function (cb) { releaseFirst = cb; }, function (err) { assert.ifError(err); });
		lock.acquire('key', function (cb) {
			order.push('second');
			throw workerError;
		}, function (err) {
			throw err;
		});
		lock.acquire('key', function (cb) {
			order.push('third');
			releaseThird = cb;
		}, function (err) { assert.ifError(err); });
		lock.acquire('key', function (cb) {
			order.push('fourth');
			cb();
		}, function (err) { assert.ifError(err); });

		assert.throws(function () { releaseFirst(); }, function (err) { return err === workerError; });
		assert.deepStrictEqual(order, ['second', 'third']);
		assert.strictEqual(lock.isBusy('key'), true);

		releaseThird();
		assert.deepStrictEqual(order, ['second', 'third', 'fourth']);
		assert.strictEqual(lock.isBusy(), false);
	});

	it('preserves the holder callback error while draining throwing queued callbacks', function () {
		var lock = new AsyncLock();
		var releaseFirst;
		var firstError = new Error('first callback failed');
		var secondError = new Error('second worker failed');
		var thirdRan = false;

		lock.acquire('key', function (cb) { releaseFirst = cb; }, function () { throw firstError; });
		lock.acquire('key', function (cb) { throw secondError; }, function (err) { throw err; });
		lock.acquire('key', function (cb) {
			thirdRan = true;
			cb();
		}, function (err) { assert.ifError(err); });

		assert.throws(function () { releaseFirst(); }, function (err) { return err === firstError; });
		assert.strictEqual(thirdRan, true);
		assert.strictEqual(lock.isBusy(), false);
	});

	it('drains a large queue of throwing callbacks without overflowing the stack', function () {
		var lock = new AsyncLock({maxPending: Infinity});
		var release;
		var firstError = new Error('error-0');
		var ran = 0;

		lock.acquire('key', function (cb) { release = cb; }, function (err) { assert.ifError(err); });

		function enqueue(index) {
			lock.acquire('key', function (cb) {
				ran++;
				throw index === 0 ? firstError : new Error('error-' + index);
			}, function (err) {
				throw err;
			});
		}

		for (var i = 0; i < 10000; i++) enqueue(i);
		assert.throws(function () { release(); }, function (err) { return err === firstError; });
		assert.strictEqual(ran, 10000);
		assert.strictEqual(lock.isBusy(), false);
	});

	it('preserves exclusion when a drained completion callback reacquires the key', function () {
		var lock = new AsyncLock();
		var releaseFirst;
		var releaseReacquired;
		var afterReacquiredRan = false;

		lock.acquire('key', function (cb) { releaseFirst = cb; }, function (err) { assert.ifError(err); });
		lock.acquire('key', function (cb) { cb(); }, function (err) {
			assert.ifError(err);
			lock.acquire('key', function (cb) { releaseReacquired = cb; }, function (err) { assert.ifError(err); });
			lock.acquire('key', function (cb) {
				afterReacquiredRan = true;
				cb();
			}, function (err) { assert.ifError(err); });
		});

		releaseFirst();
		assert.strictEqual(afterReacquiredRan, false);
		assert.strictEqual(lock.isBusy('key'), true);

		releaseReacquired();
		assert.strictEqual(afterReacquiredRan, true);
		assert.strictEqual(lock.isBusy(), false);
	});

	it('completes a 1000-batch cross-key chain without exhausting the stack', function () {
		var lock = new AsyncLock();
		var release;
		var active = {};
		var overlaps = [];
		var notifications = [];
		var expected = [];
		lock.acquire('0', function (done) { release = done; }, function (err) { assert.ifError(err); });
		function enqueue(index) {
			var keys = [String(index), String(index - 1)];
			expected.push(index);
			lock.acquire(keys, function (done) {
				keys.forEach(function (key) {
					if (active[key]) overlaps.push(key);
					active[key] = true;
				});
				keys.forEach(function (key) { delete active[key]; });
				done(null, index);
			}, function (err, value) { notifications.push(err || value); });
		}
		for (var i = 1; i <= 1000; i++) enqueue(i);
		release();
		assert.deepStrictEqual(notifications, expected);
		assert.deepStrictEqual(overlaps, []);
		assert.deepStrictEqual(Object.keys(active), []);
		assert.strictEqual(Object.keys(lock.queues).length, 0);
		assert.strictEqual(lock.isBusy(), false);
		assert.deepStrictEqual(lock._queuesToDrain, []);
		assert.strictEqual(lock._draining, false);
	});

	it('completes 1000 nested independent key releases with bounded stack depth', function () {
		var lock = new AsyncLock();
		var releases = [];
		var notifications = [];
		var expected = [];
		var errors = [];
		var depth = 0;
		var peakDepth = 0;
		function completed(err) { if (err) errors.push(err); }
		function enqueue(index) {
			var key = String(index);
			expected.push(index);
			lock.acquire(key, function (done) { releases.push(done); }, completed);
			lock.acquire(key, function (done) {
				depth++;
				peakDepth = Math.max(peakDepth, depth);
				done(null, index);
				if (index + 1 < releases.length) releases[index + 1]();
				depth--;
			}, function (err, value) { completed(err); notifications.push(value); });
		}
		for (var i = 0; i < 1000; i++) enqueue(i);
		releases[0]();
		assert.deepStrictEqual(notifications, expected);
		assert.deepStrictEqual(errors, []);
		assert(peakDepth > 1 && peakDepth <= 16, 'peak nested workers: ' + peakDepth);
		assert.strictEqual(depth, 0);
		assert.strictEqual(Object.keys(lock.queues).length, 0);
		assert.strictEqual(lock.isBusy(), false);
		assert.deepStrictEqual(lock._queuesToDrain, []);
		assert.strictEqual(lock._draining, false);
	});

	['callback', 'promise with callback worker', 'promise with returning worker'].forEach(function (mode) {
		it('completes a 5000-key ' + mode + ' batch without exhausting the stack', function () {
			var lock = new AsyncLock();
			var keys = [];
			for (var i = 0; i < 5000; i++) keys.push(String(i));
			var runs = 0;
			var held;
			var notifications = 0;
			var error;
			var result;
			function work() {
				runs++;
				held = Object.keys(lock.queues).length;
				return 42;
			}
			var worker = mode === 'promise with returning worker' ? work : function (done) { done(null, work()); };
			function verify(value) {
				assert.ifError(error);
				assert.strictEqual(value, 42);
				assert.strictEqual(runs, 1);
				assert.strictEqual(held, 5000);
				assert.strictEqual(Object.keys(lock.queues).length, 0);
			}
			if (mode === 'callback') {
				lock.acquire(keys, worker, function (err, value) {
					notifications++;
					error = err;
					result = value;
				});
				assert.strictEqual(notifications, 1);
				verify(result);
			} else {
				return lock.acquire(keys, worker).then(verify);
			}
		});
	});

	it('resumes a cross-key chain after an async holder and throwing successors without losing exclusion', function () {
		var lock = new AsyncLock();
		var release;
		var releaseMiddle;
		var active = {};
		var overlaps = [];
		var notifications = [];
		var expected = [];
		var successorNotifications = 0;
		var probes = 0;
		var firstError = new Error('first successor failed');
		var secondError = new Error('second successor failed');
		function enter(keys) {
			keys.forEach(function (key) {
				if (active[key]) overlaps.push(key);
				active[key] = true;
			});
		}
		function leave(keys) { keys.forEach(function (key) { delete active[key]; }); }
		lock.acquire('0', function (done) { release = done; }, function (err) { assert.ifError(err); });
		function enqueue(index) {
			var keys = [String(index), String(index - 1)];
			expected.push(index);
			lock.acquire(keys, function (done) {
				enter(keys);
				function finish() { leave(keys); done(null, index); }
				if (index === 500) releaseMiddle = finish;
				else finish();
			}, function (err, value) { notifications.push(err || value); });
		}
		for (var i = 1; i <= 1000; i++) enqueue(i);
		['250', '750'].forEach(function (key, index) {
			lock.acquire(key, function (done) {
				enter([key]);
				leave([key]);
				throw index === 0 ? firstError : secondError;
			}, function (err) { successorNotifications++; throw err; });
		});
		['499', '500'].forEach(function (key) {
			lock.acquire(key, function (done) {
				enter([key]);
				leave([key]);
				done();
			}, function (err) { assert.ifError(err); probes++; });
		});
		assert.throws(function () { release(); }, function (err) { return err === firstError; });
		assert.strictEqual(notifications.length, 499);
		assert.strictEqual(successorNotifications, 1);
		assert.strictEqual(probes, 0);
		assert.deepStrictEqual(Object.keys(active).sort(), ['499', '500']);
		assert.strictEqual(Object.keys(lock.queues).length, 502);
		return new Promise(function (resolve, reject) {
			setImmediate(function () {
				try {
					assert.throws(function () { releaseMiddle(); }, function (err) { return err === secondError; });
					assert.deepStrictEqual(notifications, expected);
					assert.strictEqual(successorNotifications, 2);
					assert.strictEqual(probes, 2);
					assert.deepStrictEqual(overlaps, []);
					assert.deepStrictEqual(Object.keys(active), []);
					assert.strictEqual(Object.keys(lock.queues).length, 0);
					resolve();
				} catch (error) { reject(error); }
			});
		});
	});

	it('does not hand over an unreleased task when its promise subscription throws', function () {
		var finish;
		var expected = new Error('subscription failed before release');
		function ThrowingPromise(executor) { return new Promise(executor); }
		ThrowingPromise.resolve = function () {
			return { then: function (resolve) { finish = resolve; throw expected; } };
		};
		var lock = new AsyncLock({ Promise: ThrowingPromise });
		var release;
		var active = false;
		var overlaps = 0;
		var notifications = 0;
		var successorRan = false;
		lock.acquire('key', function (done) { release = done; }, function (err) { assert.ifError(err); });
		lock.acquire('key', function () { active = true; }, function (err) { assert.ifError(err); notifications++; });
		lock.acquire('key', function (done) {
			if (active) overlaps++;
			successorRan = true;
			done();
		}, function (err) { assert.ifError(err); notifications++; });
		assert.throws(function () { release(); }, function (err) { return err === expected; });
		assert.strictEqual(successorRan, false);
		assert.strictEqual(notifications, 0);
		assert.strictEqual(lock.isBusy('key'), true);
		active = false;
		finish();
		assert.strictEqual(successorRan, true);
		assert.strictEqual(notifications, 2);
		assert.strictEqual(overlaps, 0);
		assert.strictEqual(Object.keys(lock.queues).length, 0);
	});
});
