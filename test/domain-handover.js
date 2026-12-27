'use strict';

var assert = require('assert');
var domain = require('domain');
var EventEmitter = require('events').EventEmitter;
var AsyncLock = require('../');

function inDomain(d, fn) {
	if (!d) return fn();
	d.enter();
	try {
		return fn();
	} finally {
		d.exit();
	}
}

function completed(err) { assert.ifError(err); }

describe('Domain queue handover', function () {
	var previousDomain;
	beforeEach(function () {
		previousDomain = process.domain;
		process.domain = null;
	});
	afterEach(function () { process.domain = previousDomain; });

	[false, true].forEach(function (domainReentrant) {
		it('keeps A reserved during a nested release of B (domainReentrant: ' + domainReentrant + ')', function () {
			var lock = new AsyncLock({ domainReentrant: domainReentrant });
			var d = domain.create();
			var releaseA;
			var releaseB;
			var releaseNext;
			var nextDomain;
			var restoredDomain;
			var probeDomain;
			var probeRan = false;
			var order = [];
			lock.acquire('A', function (done) { releaseA = done; }, function (err) {
				completed(err);
				order.push('A callback starts');
				inDomain(d, function () {
					releaseB();
					restoredDomain = process.domain;
					order.push('B release returns');
				});
				order.push('A callback ends');
			});
			lock.acquire('B', function (done) { releaseB = done; }, completed);
			lock.acquire('A', function (done) {
				order.push('A successor');
				nextDomain = process.domain || null;
				releaseNext = done;
			}, completed);
			lock.acquire('B', function (done) { order.push('B successor'); done(); }, completed);

			releaseA();
			assert.deepStrictEqual(order, [
				'A callback starts', 'B successor', 'B release returns', 'A callback ends', 'A successor'
			]);
			assert.strictEqual(nextDomain, null);
			assert.strictEqual(restoredDomain, d);
			if (domainReentrant) assert.strictEqual(lock.domains.A, undefined);
			inDomain(d, function () {
				lock.acquire('A', function (done) {
					probeRan = true;
					probeDomain = process.domain;
					done();
				}, completed);
			});
			assert.strictEqual(probeRan, false);
			releaseNext();
			assert.strictEqual(probeRan, true);
			if (domainReentrant) assert.strictEqual(probeDomain, d);
			assert.strictEqual(lock.isBusy(), false);
		});

		it('returns A successor errors to release A, not release B (domainReentrant: ' + domainReentrant + ')', function () {
			var lock = new AsyncLock({ domainReentrant: domainReentrant });
			var d = domain.create();
			var releaseA;
			var releaseB;
			var caughtA = null;
			var caughtB = null;
			var nextDomain;
			var expected = new Error('A successor failed');
			var order = [];
			lock.acquire('A', function (done) { releaseA = done; }, function (err) {
				completed(err);
				order.push('A callback starts');
				inDomain(d, function () {
					try { releaseB(); } catch (error) { caughtB = error; }
					order.push('B release returns');
				});
				order.push('A callback ends');
			});
			lock.acquire('B', function (done) { releaseB = done; }, completed);
			lock.acquire('A', function (done) {
				order.push('A successor');
				nextDomain = process.domain || null;
				throw expected;
			}, function (err) { throw err; });
			lock.acquire('B', function (done) { order.push('B successor'); done(); }, completed);

			try { releaseA(); } catch (error) { caughtA = error; }
			assert.strictEqual(caughtB, null);
			assert.strictEqual(caughtA, expected);
			assert.deepStrictEqual(order, [
				'A callback starts', 'B successor', 'B release returns', 'A callback ends', 'A successor'
			]);
			assert.strictEqual(nextDomain, null);
			assert.strictEqual(lock.isBusy(), false);
			assert.deepStrictEqual(lock._queuesToDrain, []);
		});
	});

	['D to no domain', 'no domain to D', 'D1 to D2'].forEach(function (transition) {
		it('preserves ownership and exclusion across ' + transition, function () {
			var lock = new AsyncLock({ domainReentrant: true });
			var holderDomain = transition === 'no domain to D' ? null : domain.create();
			var waiterDomain = transition === 'D to no domain' ? null : domain.create();
			var release;
			var releaseNext;
			var observedDomain;
			var observedOwner;
			var restoredDomain;
			var probeRan = false;
			inDomain(holderDomain, function () {
				lock.acquire('key', function (done) { release = done; }, completed);
			});
			inDomain(waiterDomain, function () {
				lock.acquire('key', function (done) {
					observedDomain = process.domain || null;
					observedOwner = lock.domains.key;
					releaseNext = done;
				}, completed);
			});
			assert.strictEqual(releaseNext, undefined);
			inDomain(holderDomain, function () {
				release();
				restoredDomain = process.domain || null;
				lock.acquire('key', function (done) { probeRan = true; done(); }, completed);
			});
			assert.strictEqual(observedDomain, waiterDomain);
			assert.strictEqual(observedOwner, waiterDomain || undefined);
			assert.strictEqual(restoredDomain, holderDomain);
			assert.strictEqual(probeRan, false);
			assert.strictEqual(lock.isBusy('key'), true);
			releaseNext();
			assert.strictEqual(probeRan, true);
			assert.strictEqual(lock.isBusy(), false);
			assert.deepStrictEqual(Object.keys(lock.domains), []);
		});
	});

	it('allows same-domain reentry without releasing the original holder', function () {
		var lock = new AsyncLock({ domainReentrant: true });
		var d = domain.create();
		var release;
		var reentrantDomain;
		var reentrantRan = false;
		var outsiderRan = false;
		inDomain(d, function () {
			lock.acquire('key', function (done) { release = done; }, completed);
			lock.acquire('key', function (done) {
				reentrantRan = true;
				reentrantDomain = process.domain;
				done();
			}, completed);
		});
		lock.acquire('key', function (done) { outsiderRan = true; done(); }, completed);
		assert.strictEqual(reentrantRan, true);
		assert.strictEqual(reentrantDomain, d);
		assert.strictEqual(lock.domains.key, d);
		assert.strictEqual(outsiderRan, false);
		inDomain(d, release);
		assert.strictEqual(outsiderRan, true);
		assert.strictEqual(lock.isBusy(), false);
	});

	it('isolates a domainless worker and its async work while restoring nested domains', function () {
		var lock = new AsyncLock({ domainReentrant: true });
		var outer = domain.create();
		var holder = domain.create();
		var nested = domain.create();
		var release;
		var seen = [];
		var restored = [];
		inDomain(holder, function () {
			lock.acquire('key', function (done) { release = done; }, completed);
		});
		var result = lock.acquire('key', function (done) {
			seen.push(process.domain || null, domain.active || null, new EventEmitter().domain || null);
			inDomain(nested, function () { seen.push(process.domain); });
			seen.push(process.domain || null, domain.active || null);
			setImmediate(function () {
				seen.push(process.domain || null);
				done();
			});
		});
		inDomain(outer, function () {
			inDomain(holder, function () {
				inDomain(holder, function () {
					release();
					restored.push(process.domain, domain.active);
				});
				restored.push(process.domain);
			});
			restored.push(process.domain);
		});
		assert.deepStrictEqual(restored, [holder, holder, holder, outer]);
		return result.then(function () {
			assert.deepStrictEqual(seen, [null, null, null, nested, null, null, null]);
			assert.strictEqual(lock.isBusy(), false);
			assert.deepStrictEqual(Object.keys(lock.domains), []);
		});
	});

	it('restores nested domains when a domainless successor and its callback throw', function () {
		var lock = new AsyncLock({ domainReentrant: true });
		var outer = domain.create();
		var holder = domain.create();
		var release;
		var caught;
		var restored = [];
		var nextDomain;
		var expected = new Error('domainless successor failed');
		inDomain(holder, function () {
			lock.acquire('key', function (done) { release = done; }, completed);
		});
		lock.acquire('key', function (done) {
			nextDomain = process.domain || null;
			throw expected;
		}, function (err) { throw err; });
		inDomain(outer, function () {
			inDomain(holder, function () {
				try { release(); } catch (err) { caught = err; }
				restored.push(process.domain, domain.active);
			});
			restored.push(process.domain);
		});
		assert.strictEqual(caught, expected);
		assert.strictEqual(nextDomain, null);
		assert.deepStrictEqual(restored, [holder, holder, outer]);
		assert.strictEqual(lock.isBusy(), false);
		assert.deepStrictEqual(lock._queuesToDrain, []);
	});

	it('does not leak a throwing domain successor into an outer domain or third lock', function () {
		var lock = new AsyncLock({ domainReentrant: true });
		var domainA = domain.create();
		var domainB = domain.create();
		var releaseA;
		var releaseB;
		var releaseC;
		var expected = new Error('domain B worker failed');
		var caught = null;
		var afterCatchDomain;
		var afterCatchActive;
		var afterReleaseADomain;
		var order = [];

		lock.acquire('a', function (done) { releaseA = done; }, completed);
		lock.acquire('b', function (done) { releaseB = done; }, completed);
		domainB.run(function () {
			lock.acquire('c', function (done) { releaseC = done; }, completed);
			lock.acquire('b', function (done) {
				throw expected;
			}, function (err) { throw err; });
		});

		lock.acquire('a', function (done) {
			try {
				releaseB();
			} catch (err) {
				caught = err;
			}
			afterCatchDomain = process.domain || null;
			afterCatchActive = domain.active || null;
			done();
		}, completed);

		domainA.run(function () {
			releaseA();
			afterReleaseADomain = process.domain;
		});

		assert.strictEqual(caught, expected);
		assert.strictEqual(afterCatchDomain, null);
		assert.strictEqual(afterCatchActive, null);
		assert.strictEqual(afterReleaseADomain, domainA);
		assert.strictEqual(process.domain || null, null);
		assert.strictEqual(domain.active || null, null);

		lock.acquire('c', function (done) {
			order.push('c entered');
			done();
		}, completed);
		assert.deepStrictEqual(order, []);
		assert.strictEqual(lock.isBusy('c'), true);
		releaseC();
		order.push('c released');
		assert.deepStrictEqual(order, ['c entered', 'c released']);
		assert.strictEqual(lock.isBusy(), false);
	});

	it('terminates domainless isolation cleanly when process.domain was assigned manually', function () {
		var lock = new AsyncLock({ domainReentrant: true });
		var outer = domain.create();
		var manual = domain.create();
		var release;
		var observedDomain;
		var observedActive;
		lock.acquire('key', function (done) { release = done; }, completed);
		lock.acquire('key', function (done) {
			observedDomain = process.domain || null;
			observedActive = domain.active || null;
			done();
		}, completed);
		inDomain(outer, function () {
			process.domain = manual;
			release();
			assert.strictEqual(process.domain, manual);
			assert.strictEqual(domain.active, outer);
			process.domain = outer;
		});
		assert.strictEqual(observedDomain, null);
		assert.strictEqual(observedActive, null);
		assert.strictEqual(process.domain || null, null);
		assert.strictEqual(domain.active || null, null);
		assert.strictEqual(lock.isBusy(), false);
	});

	[
		{ label: 'single-key callback', keys: 'a', promise: false, releaseInA: false },
		{ label: 'single-key promise', keys: 'a', promise: true, releaseInA: false },
		{ label: 'batch callback', keys: ['a', 'x'], promise: false, releaseInA: false },
		{ label: 'batch promise', keys: ['a', 'x'], promise: true, releaseInA: false },
		{ label: 'single-key callback released from domain A', keys: 'a', promise: false, releaseInA: true }
	].forEach(function (scenario) {
		it('does not leak domain when an EventEmitter listener throws (' + scenario.label + ')', function () {
			var lock = new AsyncLock({ domainReentrant: true });
			var domainA = scenario.releaseInA ? domain.create() : null;
			var domainB = domain.create();
			var releaseA;
			var releaseC;
			var expected = new Error('emitter listener failed');
			var notifications = 0;
			var receivedError = null;
			var order = [];

			lock.acquire('a', function (done) { releaseA = done; }, completed);

			var queuedPromise;
			inDomain(domainB, function () {
				lock.acquire('c', function (done) { releaseC = done; }, completed);
				var worker = scenario.promise ? function () {
					var emitter = new EventEmitter();
					emitter.on('work', function () { throw expected; });
					emitter.emit('work');
				} : function (done) {
					var emitter = new EventEmitter();
					emitter.on('work', function () { throw expected; });
					emitter.emit('work');
					done();
				};
				if (scenario.promise) {
					queuedPromise = lock.acquire(scenario.keys, worker).then(function () {
						throw new Error('Expected worker rejection');
					}, function (err) {
						notifications++;
						receivedError = err;
					});
				} else {
					lock.acquire(scenario.keys, worker, function (err) {
						notifications++;
						receivedError = err;
					});
				}
			});

			var afterReleaseDomain;
			var afterReleaseActive;
			if (domainA) {
				inDomain(domainA, function () {
					releaseA();
					afterReleaseDomain = process.domain;
					afterReleaseActive = domain.active;
				});
				assert.strictEqual(afterReleaseDomain, domainA);
				assert.strictEqual(afterReleaseActive, domainA);
			} else {
				releaseA();
			}

			assert.strictEqual(process.domain || null, null);
			assert.strictEqual(domain.active || null, null);
			assert.strictEqual(new EventEmitter().domain || null, null);

			lock.acquire('c', function (done) {
				order.push('c entered');
				done();
			}, completed);
			assert.deepStrictEqual(order, []);
			assert.strictEqual(lock.isBusy('c'), true);
			releaseC();
			order.push('c released');
			assert.deepStrictEqual(order, ['c entered', 'c released']);

			if (queuedPromise) {
				return queuedPromise.then(function () {
					assert.strictEqual(notifications, 1);
					assert.strictEqual(receivedError, expected);
					assert.strictEqual(lock.isBusy(), false);
				});
			}
			assert.strictEqual(notifications, 1);
			assert.strictEqual(receivedError, expected);
			assert.strictEqual(lock.isBusy(), false);
		});
	});
});
