'use strict';

var assert = require('assert');
var AsyncLock = require('../');

describe('Occupation timeout queue progression', function () {

	['callback', 'promise fulfillment', 'promise rejection'].forEach(function (mode) {
		it('holds the lock after occupation timeout until ' + mode + ', without notifying twice', function () {
			var lock = new AsyncLock();
			var finishFirst;
			var finishSecond;
			var order = [];
			var work = mode === 'callback' ? function (cb) {
				finishFirst = cb;
			} : function () {
				return new Promise(function (resolve, reject) {
					finishFirst = mode === 'promise rejection' ? reject : resolve;
				});
			};
			var first = lock.acquire('key', work, { maxOccupationTime: 10 });
			var second = lock.acquire('key', function (cb) {
				order.push('second');
				finishSecond = cb;
			});
			var third = lock.acquire('key', function () { order.push('third'); });

			return first.then(function () {
				assert.fail('The first task must exceed its occupation limit');
			}, function (err) {
				assert(err instanceof AsyncLock.AsyncLockMaxOccupationTimeError);
				assert.deepEqual(order, []);
				assert(lock.isBusy('key'));
				order.push('error');
				return Promise.resolve().then(function () {
					assert.deepEqual(order, ['error'], 'notification alone must not release the lock');
					order.push('cleanup');
					finishFirst();
				}).then(function () {
					assert.deepEqual(order, ['error', 'cleanup', 'second']);
					finishFirst();
					assert(lock.isBusy('key'));
					assert.deepEqual(order, ['error', 'cleanup', 'second'], 'duplicate completion must not release the next holder');
					finishSecond();
					return Promise.all([second, third]);
				});
			}).then(function () {
				assert.deepEqual(order, ['error', 'cleanup', 'second', 'third']);
				assert(!lock.isBusy());
			});
		});
	});

	it('notifies a callback once and lets it finish cleanup before releasing the lock', function () {
		var lock = new AsyncLock();
		var finish;
		var settlements = 0;
		var order = [];
		var cleanup = new Promise(function (resolve, reject) {
			lock.acquire('key', function (cb) { finish = cb; }, function (err) {
				settlements++;
				Promise.resolve().then(function () {
					assert(err instanceof AsyncLock.AsyncLockMaxOccupationTimeError);
					assert.deepStrictEqual(order, []);
					assert(lock.isBusy('key'));
					order.push('cleanup');
					finish();
				}).then(resolve, reject);
			}, { maxOccupationTime: 10 });
		});
		var next = lock.acquire('key', function () { order.push('next'); });
		return cleanup.then(function () { return next; }).then(function () {
			assert.deepStrictEqual(order, ['cleanup', 'next']);
			assert.strictEqual(settlements, 1);
			assert(!lock.isBusy());
		});
	});

	['callback', 'promise'].forEach(function (mode) {
		it('still releases a ' + mode + ' worker at maxExecutionTime after occupation timeout', function () {
			var lock = new AsyncLock();
			var finish;
			var finishNext;
			var settlements = 0;
			var order = [];
			var work = mode === 'callback' ? function (cb) { finish = cb; } : function () {
				return new Promise(function (resolve) { finish = resolve; });
			};
			var first = new Promise(function (resolve, reject) {
				lock.acquire('key', work, function (err) {
					settlements++;
					try {
						assert(err instanceof AsyncLock.AsyncLockMaxOccupationTimeError);
						assert.deepStrictEqual(order, []);
						resolve();
					} catch (error) { reject(error); }
				}, { maxOccupationTime: 10, maxExecutionTime: 30 });
			});
			var nextStarted = new Promise(function (resolve) {
				lock.acquire('key', function (cb) {
					order.push('next');
					finishNext = cb;
					resolve();
				}, function (err) { assert.ifError(err); });
			});
			var last = lock.acquire('key', function () { order.push('last'); });
			return first.then(function () {
				assert.deepStrictEqual(order, []);
				assert(lock.isBusy('key'));
				return nextStarted;
			}).then(function () {
				finish();
				return Promise.resolve().then(function () {
					assert.deepStrictEqual(order, ['next'], 'late completion must not release the next holder');
					assert.strictEqual(settlements, 1);
					finishNext();
					return last;
				});
			}).then(function () {
				assert.deepStrictEqual(order, ['next', 'last']);
				assert.strictEqual(settlements, 1);
				assert(!lock.isBusy());
			});
		});
	});

	it('does not release the active holder when a waiting task expires', function () {
		var lock = new AsyncLock();
		var finishHolder;
		var started = false;
		var holder = lock.acquire('key', function (cb) { finishHolder = cb; });
		var expired = lock.acquire('key', function () {
			assert.fail('An expired waiter must not run');
		}, { maxOccupationTime: 10 });
		var next = lock.acquire('key', function () { started = true; });
		return expired.then(function () {
			assert.fail('The waiting task must exceed its occupation limit');
		}, function (err) {
			assert.match(err.message, /Maximum occupation time/);
			assert(!started);
			assert(lock.isBusy('key'));
			finishHolder();
			return Promise.all([holder, next]);
		}).then(function () {
			assert(started);
			assert(!lock.isBusy());
		});
	});
});
