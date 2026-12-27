'use strict';

var assert = require('assert');
var fs = require('fs');
var path = require('path');
var types = require('util').types;
var vm = require('vm');
var source = fs.readFileSync(path.join(__dirname, '../lib/index.js'), 'utf8');

describe('Browser script', function () {
	[
		{ description: 'native errors' },
		{ description: 'native errors without captureStackTrace', noCapture: true },
		{ description: 'ES5 errors without setPrototypeOf', noSetPrototype: true },
		{ description: 'ES5 errors without setPrototypeOf or captureStackTrace', noSetPrototype: true, noCapture: true }
	].forEach(function (environment) {
		it('constructs ' + environment.description + ' with non-enumerable error properties', function () {
			var context = vm.createContext({});
			if (environment.noCapture) {
				vm.runInContext('Error.captureStackTrace = undefined;', context);
			}
			if (environment.noSetPrototype) {
				vm.runInContext('Object.setPrototypeOf = undefined;', context);
			}
			vm.runInContext(source, context);
			var ContextError = vm.runInContext('Error', context);
			[
				['AsyncLockError', 'key'],
				['AsyncLockTimeoutError', 'async-lock timed out in queue key'],
				['AsyncLockMaxOccupationTimeError', 'Maximum occupation time is exceeded in queue key'],
				['AsyncLockMaxExecutionTimeError', 'Maximum execution time is exceeded key'],
				['AsyncLockMaxPendingError', 'Too many pending tasks in queue key']
			].forEach(function (entry) {
				var name = entry[0];
				var ErrorType = context.AsyncLock[name];
				var bareError = ErrorType;
				[new ErrorType('key'), context.AsyncLock[name]('key'), bareError('key')].forEach(function (error) {
					assert(error instanceof ContextError);
					assert(error instanceof context.AsyncLock.AsyncLockError);
					assert(error instanceof ErrorType);
					assert.strictEqual(Object.getPrototypeOf(error), ErrorType.prototype);
					assert.strictEqual(error.name, name);
					assert.strictEqual(error.message, entry[1]);
					assert.strictEqual(typeof error.stack, 'string');
					if (!environment.noSetPrototype) {
						assert.strictEqual(types.isNativeError(error), true);
						if (typeof Error.isError === 'function') {
							assert.strictEqual(Error.isError(error), true);
						}
						if (typeof global.structuredClone === 'function') {
							assert.strictEqual(global.structuredClone(error).message, error.message);
						}
					}
					['name', 'message', 'stack'].forEach(function (property) {
						var descriptor = Object.getOwnPropertyDescriptor(error, property);
						assert.strictEqual(descriptor.enumerable, false);
						assert.strictEqual(descriptor.configurable, true);
						if (property !== 'stack' || environment.noCapture) {
							assert.strictEqual(descriptor.writable, true);
						}
					});
					var json = JSON.parse(JSON.stringify(error));
					if (name === 'AsyncLockError') {
						assert.deepStrictEqual(json, {});
					} else {
						assert.strictEqual(Object.getOwnPropertyDescriptor(error, 'key').enumerable, true);
						assert.deepStrictEqual(json, { key: 'key' });
					}
				});
				assert.strictEqual(Object.prototype.hasOwnProperty.call(context.AsyncLock, 'key'), false);
				var constructor = Object.getOwnPropertyDescriptor(ErrorType.prototype, 'constructor');
				assert.strictEqual(constructor.value, ErrorType);
				assert.strictEqual(constructor.enumerable, false);
				assert.strictEqual(constructor.writable, true);
				assert.strictEqual(constructor.configurable, true);
			});
		});
	});

	it('constructs and enforces maxPending without Number.isInteger', function () {
		var context = vm.createContext({ setTimeout: setTimeout, clearTimeout: clearTimeout });
		vm.runInContext('Number.isInteger = undefined;', context);
		vm.runInContext(source, context);
		assert.strictEqual(vm.runInContext('Number.isInteger', context), undefined);
		assert.strictEqual(new context.AsyncLock().maxPending, context.AsyncLock.DEFAULT_MAX_PENDING);
		[
			[Infinity, Infinity], [0, 0], [-0, -0], [1, 1], [42, 42],
			[-1], [1.5], ['3'], ['0'], [NaN], [-Infinity], [null], [undefined], [true], [Object(1)]
		].forEach(function (entry) {
			var expected = entry.length === 2 ? entry[1] : context.AsyncLock.DEFAULT_MAX_PENDING;
			var lock = new context.AsyncLock({ maxPending: entry[0] });
			assert.strictEqual(lock.maxPending, expected);
			var release;
			var error;
			var ran = false;
			lock.acquire('key', function (done) { release = done; }, function (err) { assert.ifError(err); });
			lock.acquire('key', function (done) { ran = true; done(); }, function (err) { error = err; });
			assert.strictEqual(ran, false);
			assert.strictEqual(lock.queues.key.length, expected === 0 ? 0 : 1);
			release();
			assert.strictEqual(ran, expected !== 0);
			if (expected === 0) {
				assert(error instanceof context.AsyncLock.AsyncLockMaxPendingError);
			} else {
				assert.ifError(error);
			}
			assert.strictEqual(lock.isBusy(), false);
		});
	});

	it('loads without CommonJS and serializes asynchronous work', function () {
		var context = vm.createContext({ setTimeout: setTimeout, clearTimeout: clearTimeout });
		vm.runInContext(source, context);
		assert.strictEqual(typeof context.AsyncLock, 'function');
		var lock = new context.AsyncLock();
		var order = [];
		return Promise.all([
			lock.acquire('key', function () {
				return new Promise(function (resolve) {
					setTimeout(function () { order.push(1); resolve(); }, 5);
				});
			}),
			lock.acquire('key', function () { order.push(2); })
		]).then(function () {
			assert.deepStrictEqual(order, [1, 2]);
			assert.strictEqual(lock.isBusy(), false);
			assert.throws(function () { lock.acquire('key', null); }, context.AsyncLock.AsyncLockError);
			assert.throws(function () { return new context.AsyncLock({ domainReentrant: true }); }, /process.domain/);
		});
	});

	it('retains CommonJS error constructor identities', function () {
		var AsyncLock = require('../');
		var errors = require('../lib/errors');
		Object.keys(errors).forEach(function (name) {
			assert.strictEqual(AsyncLock[name], errors[name]);
		});
	});
});
