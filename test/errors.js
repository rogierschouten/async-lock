'use strict';

var assert = require('assert');
var types = require('util').types;
var AsyncLock = require('../');

function check(error, name, message) {
	assert.strictEqual(typeof AsyncLock[name], 'function');
	assert(error instanceof AsyncLock[name]);
	assert(error instanceof AsyncLock.AsyncLockError);
	assert(error instanceof Error);
	assert.strictEqual(types.isNativeError(error), true);
	if (typeof Error.isError === 'function') {
		assert.strictEqual(Error.isError(error), true);
	}
	if (typeof global.structuredClone === 'function') {
		assert.strictEqual(global.structuredClone(error).message, error.message);
	}
	assert.strictEqual(error.name, name);
	assert.strictEqual(error.message, message);
	assert.strictEqual(typeof error.stack, 'string');
	['name', 'message'].forEach(function (property) {
		var descriptor = Object.getOwnPropertyDescriptor(error, property);
		assert.strictEqual(descriptor.enumerable, false);
		assert.strictEqual(descriptor.writable, true);
		assert.strictEqual(descriptor.configurable, true);
	});
	assert.strictEqual(Object.getOwnPropertyDescriptor(error, 'stack').enumerable, false);
	var constructor = Object.getOwnPropertyDescriptor(AsyncLock[name].prototype, 'constructor');
	assert.strictEqual(constructor.value, AsyncLock[name]);
	assert.strictEqual(constructor.enumerable, false);
	assert.strictEqual(constructor.writable, true);
	assert.strictEqual(constructor.configurable, true);
	var json = JSON.parse(JSON.stringify(error));
	['name', 'message', 'stack', 'constructor'].forEach(function (property) {
		assert.strictEqual(Object.prototype.hasOwnProperty.call(json, property), false);
	});
	if (Object.prototype.hasOwnProperty.call(error, 'key')) {
		assert.strictEqual(Object.getOwnPropertyDescriptor(error, 'key').enumerable, true);
		assert.strictEqual(json.key, error.key);
	}
}

describe('Recognisable lock errors', function () {
	Object.keys(require('../lib/errors')).forEach(function (name) {
		it('constructs ' + name + ' with native identity and a clean stack', function () {
			function createError() {
				return new AsyncLock[name]('key');
			}
			var error = createError();
			check(error, name, error.message);
			assert.strictEqual(Object.getPrototypeOf(error), AsyncLock[name].prototype);
			assert(error.stack.split('\n')[1].indexOf('createError') !== -1);
		});

		it('constructs ' + name + ' safely when called without new', function () {
			var ctor = AsyncLock[name];
			var fromMethod = AsyncLock[name]('key');
			var fromBare = ctor('key');
			[fromMethod, fromBare].forEach(function (error) {
				check(error, name, error.message);
				assert.strictEqual(Object.getPrototypeOf(error), ctor.prototype);
			});
			assert.strictEqual(Object.prototype.hasOwnProperty.call(AsyncLock, 'key'), false);
		});
	});

	[true, false].forEach(function (ownConstructor) {
		it('preserves an external subclass with an ' + (ownConstructor ? 'own' : 'inherited') + ' constructor', function () {
			function CustomError(message) {
				return AsyncLock.AsyncLockError.call(this, message);
			}
			CustomError.prototype = Object.create(AsyncLock.AsyncLockError.prototype);
			if (ownConstructor) {
				Object.defineProperty(CustomError.prototype, 'constructor', {
					value: CustomError,
					writable: true,
					configurable: true,
					enumerable: false
				});
			}
			var error = new CustomError('custom failure');
			check(error, 'AsyncLockError', 'custom failure');
			assert(error instanceof CustomError);
			assert.strictEqual(Object.getPrototypeOf(error), CustomError.prototype);
		});
	});

	it('exports a base error for invalid acquire arguments', function () {
		try {
			new AsyncLock().acquire('key', null);
			assert.fail('An invalid worker must throw');
		} catch (error) {
			check(error, 'AsyncLockError', 'You must pass a function to execute');
		}
	});

	it('reports a typed queue-wait timeout', function () {
		var lock = new AsyncLock();
		var release;
		var holder = lock.acquire('key', function (cb) { release = cb; });
		return lock.acquire('key', function () {
			assert.fail('Timed-out work must not run');
		}, { timeout: 10 }).then(function () {
			assert.fail('The waiter must time out');
		}, function (error) {
			release();
			check(error, 'AsyncLockTimeoutError', 'async-lock timed out in queue key');
			assert.strictEqual(error.key, 'key');
			return holder;
		});
	});

	[
		['maxOccupationTime', 'AsyncLockMaxOccupationTimeError', 'Maximum occupation time is exceeded in queue key'],
		['maxExecutionTime', 'AsyncLockMaxExecutionTimeError', 'Maximum execution time is exceeded key']
	].forEach(function (entry) {
		it('reports a typed ' + entry[0] + ' error', function () {
			var opts = {};
			opts[entry[0]] = 10;
			var release;
			return new AsyncLock().acquire('key', function (cb) { release = cb; }, opts).then(function () {
				assert.fail('The task must time out');
			}, function (error) {
				release();
				check(error, entry[1], entry[2]);
				assert.strictEqual(error.key, 'key');
			});
		});
	});

	it('reports a typed pending-limit error in callback mode', function (done) {
		var lock = new AsyncLock({ maxPending: 0 });
		var release;
		lock.acquire('key', function (cb) { release = cb; });
		lock.acquire('key', function (cb) {
			cb(new Error('Must not run'));
		}, function (error) {
			release();
			try {
				check(error, 'AsyncLockMaxPendingError', 'Too many pending tasks in queue key');
				assert.strictEqual(error.key, 'key');
				done();
			} catch (failure) { done(failure); }
		});
	});

	it('preserves the original worker error', function () {
		var failure = new Error('worker failed');
		return new AsyncLock().acquire('key', function () { throw failure; }).then(function () {
			assert.fail('The worker must reject');
		}, function (error) {
			assert.strictEqual(error, failure);
		});
	});
});
