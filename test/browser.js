'use strict';

var assert = require('assert');
var fs = require('fs');
var path = require('path');
var vm = require('vm');
var source = fs.readFileSync(path.join(__dirname, '../lib/index.js'), 'utf8');

describe('Browser script', function () {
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
