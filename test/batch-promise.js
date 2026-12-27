'use strict';

var assert = require('assert');
var asyncHooks = require('async_hooks');
var AsyncLock = require('../');

describe('Promise batch completion', function () {
	[
		['native', Promise],
		['Q', require('q').Promise],
		['Bluebird', require('bluebird')]
	].forEach(function (implementation) {
		var PromiseImpl = implementation[1];

		describe(implementation[0], function () {
			it('resolves a callback result that reacquires an outer key', function () {
				var lock = new AsyncLock({ Promise: PromiseImpl });
				return lock.acquire(['a', 'b'], function (done) {
					done(null, lock.acquire('a', function () { return 42; }));
				}).then(function (value) {
					assert.strictEqual(value, 42);
					assert.strictEqual(lock.isBusy(), false);
				});
			});

			it('hands over a then b before done returns and permits immediate reacquisition', function () {
				var lock = new AsyncLock({ Promise: PromiseImpl });
				var finish;
				var order = [];
				var batch = lock.acquire(['a', 'b'], function (done) { finish = done; });
				['a', 'b'].forEach(function (key) {
					lock.acquire(key, function (done) {
						order.push(key);
						done();
					}, function (err) { assert.ifError(err); });
				});
				finish();
				order.push('done returned');
				var error;
				var reacquired = false;
				lock.acquire('a', function (done) {
					reacquired = true;
					done();
				}, function (err) { error = err; }, { maxPending: 0 });
				assert.ifError(error);
				assert.strictEqual(reacquired, true);
				assert.deepStrictEqual(order, ['a', 'b', 'done returned']);
				assert.strictEqual(lock.isBusy(), false);
				return batch;
			});

			it('adopts a callback thenable once, after releasing every key', function () {
				var lock = new AsyncLock({ Promise: PromiseImpl });
				var calls = 0;
				var busyOnRead = [];
				var result = {};
				Object.defineProperty(result, 'then', {
					get: function () {
						busyOnRead.push(lock.isBusy());
						return function (resolve) { calls++; resolve(42); };
					}
				});
				return lock.acquire(['a', 'b', 'c'], function (done) {
					done(null, result);
				}).then(function (value) {
					assert.strictEqual(value, 42);
					assert.strictEqual(calls, 1);
					assert(busyOnRead.length > 0);
					busyOnRead.forEach(function (busy) { assert.strictEqual(busy, false); });
				});
			});

			['callback', 'async-callback', 'return', 'promise'].forEach(function (mode) {
				[[], ['a', 'b', 'a']].forEach(function (input) {
					it('completes a ' + mode + ' worker with ' + JSON.stringify(input), function () {
						var lock = new AsyncLock({ Promise: PromiseImpl });
						var keys = Object.freeze(input.slice());
						var runs = 0;
						var worker = mode.indexOf('callback') !== -1 ? function (done) {
							runs++;
							assert.strictEqual(arguments.length, 1);
							assert.strictEqual(done.length, 2);
							function finish() {
								// A user-supplied third argument must not become a rejection flag.
								done(null, 42, true);
								done(new Error('duplicate completion'));
							}
							if (mode === 'async-callback') setImmediate(finish);
							else finish();
						} : function () {
							runs++;
							assert.strictEqual(arguments.length, 0);
							return mode === 'promise' ? new PromiseImpl(function (resolve) {
								setImmediate(function () { resolve(42); });
							}) : 42;
						};
						return lock.acquire(keys, worker).then(function (value) {
							assert.strictEqual(value, 42);
							assert.strictEqual(runs, 1);
							assert.deepStrictEqual(keys, input);
							assert.strictEqual(lock.isBusy(), false);
						});
					});
				});
			});

			[null, undefined, false, 0, ''].forEach(function (reason, index) {
				['throw', 'callback-throw', 'reject', 'async-reject', 'callback-result'].forEach(function (mode) {
					it('preserves falsy reason ' + index + ' from ' + mode, function () {
						var lock = new AsyncLock({ Promise: PromiseImpl });
						var worker = mode === 'callback-throw' || mode === 'callback-result' ? function (done) {
							if (mode === 'callback-throw') throw reason;
							done(null, PromiseImpl.reject(reason));
						} : function () {
							if (mode === 'throw') throw reason;
							return mode === 'async-reject' ? new PromiseImpl(function (resolve, reject) {
								setImmediate(function () { reject(reason); });
							}) : PromiseImpl.reject(reason);
						};
						var failed = lock.acquire(['a', 'b', 'c'], worker);
						var next = lock.acquire(['a', 'b', 'c'], function (done) { done(null, 'next'); });
						return failed.then(function () {
							throw new Error('The batch must reject');
						}, function (error) {
							assert.strictEqual(error, reason);
						}).then(function () { return next; }).then(function (value) {
							assert.strictEqual(value, 'next');
							assert.strictEqual(lock.isBusy(), false);
						});
					});
				});
			});

			it('honors skipQueue at each batch key', function () {
				var lock = new AsyncLock({ Promise: PromiseImpl });
				var releases = {};
				var order = [];
				['a', 'b'].forEach(function (key) {
					lock.acquire(key, function (done) { releases[key] = done; }, function (err) { assert.ifError(err); });
					lock.acquire(key, function (done) { order.push(key); done(); }, function (err) { assert.ifError(err); });
				});
				var batch = lock.acquire(['a', 'b'], function (done) {
					order.push('batch');
					done(null, 42);
				}, Object.freeze({ skipQueue: true }));
				releases.a();
				assert.deepStrictEqual(order, []);
				releases.b();
				return batch.then(function (value) {
					assert.strictEqual(value, 42);
					assert.deepStrictEqual(order, ['batch', 'a', 'b']);
					assert.strictEqual(lock.isBusy(), false);
				});
			});
		});
	});

	it('allocates only the result and observer promises for a synchronous 100-key callback batch', function () {
		var lock = new AsyncLock();
		var keys = [];
		for (var i = 0; i < 100; i++) keys.push('key' + i);
		var count = 0;
		var hook = asyncHooks.createHook({
			init: function (id, type) { if (type === 'PROMISE') count++; }
		});
		var observed;
		hook.enable();
		try {
			observed = lock.acquire(keys, function (done) { done(null, 42); }).then(function (value) {
				assert.strictEqual(value, 42);
				assert.strictEqual(lock.isBusy(), false);
			});
		} finally {
			hook.disable();
		}
		assert.strictEqual(count, 2);
		return observed;
	});

	it('keeps private rejection flags out of public completion callbacks', function () {
		var lock = new AsyncLock();
		return new Promise(function (resolve, reject) {
			lock.acquire(['a', 'b'], function () { return Promise.reject(false); }, function (err, value) {
				try {
					assert.strictEqual(arguments.length, 2);
					assert.strictEqual(err, false);
					assert.strictEqual(value, undefined);
					resolve();
				} catch (error) { reject(error); }
			});
		});
	});
});
