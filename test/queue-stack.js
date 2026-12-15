'use strict';

var assert = require('assert');
var AsyncLock = require('../');

describe('Synchronous queue handover', function () {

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
});
