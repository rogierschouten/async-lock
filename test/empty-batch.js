'use strict';

var assert = require('assert');
var AsyncLock = require('../index');

describe('Empty batch callback mode', function () {
	[false, true].forEach(function (promise) {
		it('delivers a ' + (promise ? 'promised' : 'synchronous') + ' return value', function () {
			var lock = new AsyncLock();
			var result;
			var calls = 0;
			lock.acquire([], function () { return promise ? Promise.resolve(42) : 42; }, function (error, value) {
				assert.ifError(error);
				calls++;
				result = value;
			});
			return Promise.resolve().then(function () {
				assert.strictEqual(calls, 1);
				assert.strictEqual(result, 42);
				assert.strictEqual(lock.isBusy(), false);
			});
		});
	});

	it('delivers a thrown worker error to the callback', function () {
		var lock = new AsyncLock();
		var error = new Error('worker failed');
		var result;
		lock.acquire([], function () { throw error; }, function (err) { result = err; });
		return Promise.resolve().then(function () { assert.strictEqual(result, error); });
	});

	it('catches callback-style worker errors and ignores duplicate completion', function () {
		var lock = new AsyncLock();
		var error = new Error('worker failed');
		var result;
		var errorCalls = 0;
		lock.acquire([], function (done) { throw error; }, function (err) {
			errorCalls++;
			result = err;
		});
		assert.strictEqual(result, error);
		assert.strictEqual(errorCalls, 1);
		var calls = 0;
		lock.acquire([], function (done) { done(null, 42); done(null, 43); }, function (err, value) {
			assert.ifError(err);
			assert.strictEqual(value, 42);
			calls++;
		});
		assert.strictEqual(calls, 1);
	});

	['success', 'error', 'throw'].forEach(function (mode) {
		it('propagates the original completion callback error after synchronous worker ' + mode, function () {
			var lock = new AsyncLock();
			var workerError = new Error('worker failed');
			var callbackError = new Error('completion failed');
			var calls = 0;
			var receivedError;
			var receivedValue;
			var finish;
			assert.throws(function () {
				lock.acquire([], function (done) {
					finish = done;
					if (mode === 'throw') throw workerError;
					if (mode === 'error') done(workerError);
					else done(null, 42);
				}, function (err, value) {
					calls++;
					receivedError = err;
					receivedValue = value;
					throw callbackError;
				});
			}, function (err) { return err === callbackError; });
			assert.strictEqual(calls, 1);
			assert.strictEqual(receivedError, mode === 'success' ? null : workerError);
			assert.strictEqual(receivedValue, mode === 'success' ? 42 : undefined);
			finish(null, 43);
			assert.strictEqual(calls, 1);
		});
	});

	[false, true].forEach(function (failed) {
		it('propagates the original completion callback error after asynchronous ' + (failed ? 'failure' : 'success'), function (testDone) {
			var lock = new AsyncLock();
			var workerError = new Error('worker failed');
			var callbackError = new Error('completion failed');
			var calls = 0;
			var receivedError;
			lock.acquire([], function (done) {
				setImmediate(function () {
					try {
						assert.throws(function () {
							if (failed) done(workerError);
							else done();
						}, function (err) { return err === callbackError; });
						assert.strictEqual(calls, 1);
						assert.strictEqual(receivedError, failed ? workerError : undefined);
						done(null, 43);
						assert.strictEqual(calls, 1);
					} catch (err) { return testDone(err); }
					testDone();
				});
			}, function (err) {
				calls++;
				receivedError = err;
				throw callbackError;
			});
		});
	});

	it('ignores a worker error thrown after done returns normally', function () {
		var lock = new AsyncLock();
		var calls = 0;
		var receivedError;
		var receivedValue;
		lock.acquire([], function (done) {
			done(null, 42);
			throw new Error('worker failed after completion');
		}, function (err, value) {
			calls++;
			receivedError = err;
			receivedValue = value;
		});
		assert.strictEqual(calls, 1);
		assert.strictEqual(receivedError, null);
		assert.strictEqual(receivedValue, 42);
	});

	['return', 'resolve', 'throw', 'reject'].forEach(function (mode) {
		it('preserves completion callback errors in the promise continuation for worker ' + mode, function () {
			var lock = new AsyncLock();
			var workerError = new Error('worker failed');
			var callbackError = new Error('completion failed');
			var failed = mode === 'throw' || mode === 'reject';
			var calls = 0;
			var receivedError;
			var receivedValue;
			var continuation;
			var promiseTry = lock._promiseTry;
			// Observe the native continuation, which callback-mode acquire does not return.
			lock._promiseTry = function (fn) {
				var result = promiseTry.call(this, fn);
				return {
					then: function (onFulfilled, onRejected) {
						continuation = result.then(onFulfilled, onRejected);
						return continuation;
					}
				};
			};
			lock.acquire([], function () {
				if (mode === 'throw') throw workerError;
				if (mode === 'reject') return Promise.reject(workerError);
				return mode === 'resolve' ? Promise.resolve(42) : 42;
			}, function (err, value) {
				calls++;
				receivedError = err;
				receivedValue = value;
				throw callbackError;
			});
			return continuation.then(function () {
				throw new Error('Completion callback error must reject the continuation');
			}, function (err) {
				assert.strictEqual(err, callbackError);
				assert.strictEqual(calls, 1);
				assert.strictEqual(receivedError, failed ? workerError : undefined);
				assert.strictEqual(receivedValue, failed ? undefined : 42);
			});
		});
	});

	it('reports invalid workers consistently for empty batches', function () {
		var lock = new AsyncLock();
		assert.throws(function () { lock.acquire([], null); }, AsyncLock.AsyncLockError);
	});
});
