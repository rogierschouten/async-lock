# async-lock

Lock on asynchronous code

[![CI](https://github.com/rogierschouten/async-lock/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/rogierschouten/async-lock/actions/workflows/ci.yml)

* ES6 promise supported
* Multiple keys lock supported
* Timeout supported
* Occupation time limit supported
* Execution time limit supported
* Pending task limit supported
* Domain reentrant supported

## Disclaimer

I did not create this package. I was granted the ownership because it was no longer being maintained, and I volunteered to fix a bug.
I will not do any maintenance on it other than merge PRs.

**DO NOT EXPECT ME TO ADD FEATURES OR FIX BUGS.  PRs WELCOME**


## Why do you need locking on single threaded nodejs?

Nodejs is single threaded, and the code execution never gets interrupted inside an event loop, so locking is unnecessary? This is true ONLY IF your critical section can be executed inside a single event loop.
However, if you have any async code inside your critical section (it can be simply triggered by any I/O operation, or timer), your critical logic will across multiple event loops, therefore it's not concurrency safe!

Consider the following code
```js
redis.get('key', function(err, value) {
	redis.set('key', value * 2);
});
```
The above code simply multiply a redis key by 2.
However, if two users run concurrently, the execution order may like this
```
user1: redis.get('key') -> 1
user2: redis.get('key') -> 1
user1: redis.set('key', 1 x 2) -> 2
user2: redis.set('key', 1 x 2) -> 2
```
Obviously it's not what you expected


With asyncLock, you can easily write your async critical section
```js
lock.acquire('key', function(cb) {
	// Concurrency safe
	redis.get('key', function(err, value) {
		redis.set('key', value * 2, cb);
	});
}, function(err, ret) {
});
```

## Get Started

In a browser, load `lib/index.js` as a classic script. It exposes `AsyncLock`
without a module loader or a bundler:

```html
<script src="https://cdn.jsdelivr.net/npm/async-lock/lib/index.js"></script>
<script>
  var lock = new AsyncLock();
  lock.acquire('key', function () { return 'done'; });
</script>
```

The script includes the typed error constructors as properties of `AsyncLock`.
Use a browser with native `Promise` support or pass `opts.Promise`. Node's
`domainReentrant` option requires a `process.domain` implementation and is not
available in a plain browser. CommonJS imports continue to work as before.

```js
var AsyncLock = require('async-lock');
var lock = new AsyncLock();

/**
 * @param {String|Array} key 	resource key or keys to lock
 * @param {function} fn 	execute function
 * @param {function} cb 	(optional) callback function, otherwise will return a promise
 * @param {Object} opts 	(optional) options
 */
lock.acquire(key, function(done) {
	// async work
	done(err, ret);
}, function(err, ret) {
	// lock released
}, opts);

// Promise mode
lock.acquire(key, function() {
	// return value or promise
}, opts).then(function() {
	// lock released
});
```

## Error Handling

```js
// Callback mode
lock.acquire(key, function(done) {
	done(new Error('error'));
}, function(err, ret) {
	console.log(err.message) // output: error
});

// Promise mode
lock.acquire(key, function() {
	throw new Error('error');
}).catch(function(err) {
	console.log(err.message) // output: error
});
```

## Acquire multiple keys

```js
lock.acquire([key1, key2], fn, cb);
```

Keys are acquired one at a time in the order provided. Repeated keys are acquired
once, in the order of their first occurrence. The key array is not modified.
Callers locking overlapping sets of keys concurrently must use a consistent key
order to avoid deadlocks.

Batch acquisition and queue handover use iterative loops. This avoids the stack
overflows that nested acquisitions and synchronous cross-key releases could
cause. A queued task advances its key only after releasing it, including when
its completion callback throws. A throw before release leaves that key's waiters
blocked. Regression tests in `test/queue-stack.js` cover 1,000 linked batches,
5,000-key callback and promise batches, and 10,000 synchronous waiters, including
asynchronous pauses and throwing successors. These changes do not remove the
need for a consistent key order or the configured queue and time limits.

In Promise mode, a callback-style worker's `done(err, value)` releases the held
keys synchronously before the returned batch promise adopts `value`. This lets
`done(null, lock.acquire(firstKey, nextWorker))` complete without holding
`firstKey` while awaiting the result.
Returning that acquisition directly from a promise-style worker still waits for
it before releasing the keys. The batch uses one result promise, without a
promise per key. Regression tests in `test/batch-promise.js` cover this behavior
with native promises, Q and Bluebird, including falsy rejection reasons.

`timeout` applies separately to each key. If acquisition fails before `fn` starts
because of `timeout`, `maxPending`, `maxOccupationTime`, or `maxExecutionTime`,
the batch releases any locks it has acquired and removes its pending queue entries.
The worker is not run. Once `fn` has started, `maxOccupationTime` only reports an
error; all acquired locks remain held until the worker completes or
`maxExecutionTime` expires.

## Domain reentrant lock

Lock is reentrant in the same domain

```js
var domain = require('domain');
var lock = new AsyncLock({domainReentrant : true});

var d = domain.create();
d.run(function() {
	lock.acquire('key', function() {
		//Enter lock
		return lock.acquire('key', function() {
			//Enter same lock twice
		});
	});
});
```

## Options

Options passed to `acquire` override the constructor defaults for that acquisition.
Passing `0` for `timeout`, `maxOccupationTime`, or `maxExecutionTime` disables that
timer. Passing `maxPending: 0` allows immediate acquisition of a free key but
rejects an acquisition that would need to wait in its queue.

```js
// Specify timeout - max amount of time an item can remain in the queue before acquiring the lock
var lock = new AsyncLock({timeout: 5000});
lock.acquire(key, fn, function(err, ret) {
	// timed out error will be returned here if lock not acquired in given time
});

// Specify max occupation time - max amount of time allowed between entering the queue and completing execution
var lock = new AsyncLock({maxOccupationTime: 3000});
lock.acquire(key, fn, function(err, ret) {
	// occupation time exceeded error will be returned here if job not completed in given time
	// A running worker keeps its locks until it completes or maxExecutionTime expires.
});

// Specify max execution time - max amount of time allowed between acquiring the lock and completing execution
var lock = new AsyncLock({maxExecutionTime: 3000});
lock.acquire(key, fn, function(err, ret) {
	// execution time exceeded error will be returned here if job not completed in given time
	// The locks are released, so queued tasks can start even if fn is still running.
});

// Set max pending tasks - max number of tasks allowed in the queue at a time
var lock = new AsyncLock({maxPending: 1000});
lock.acquire(key, fn, function(err, ret) {
	// Handle too much pending error
})

// Whether there is any running or pending async function
lock.isBusy();

// Use your own promise library instead of the global Promise variable
var lock = new AsyncLock({Promise: require('bluebird')}); // Bluebird
var lock = new AsyncLock({Promise: require('q')}); // Q

// Add a task to the front of the queue waiting for a given lock
lock.acquire(key, fn1, cb); // runs immediately
lock.acquire(key, fn2, cb); // added to queue
lock.acquire(key, priorityFn, cb, {skipQueue: true}); // jumps queue and runs before fn2
```

## Recognising lock errors

Errors raised by the lock inherit from `AsyncLock.AsyncLockError` and `Error`.
Errors thrown or returned by your worker are passed through unchanged:

```js
lock.acquire(key, fn).catch(function (err) {
	if (err instanceof AsyncLock.AsyncLockTimeoutError) {
		// The task waited too long to acquire its key.
	} else if (err instanceof AsyncLock.AsyncLockError) {
		// Another lock error, such as a pending limit or execution timeout.
	} else {
		throw err; // The worker's own error.
	}
});
```

The exported queue error types are `AsyncLockTimeoutError`,
`AsyncLockMaxOccupationTimeError`, `AsyncLockMaxExecutionTimeError` and
`AsyncLockMaxPendingError`. Each has a `key` property naming the affected queue.
They are available on the `AsyncLock` constructor and reach both callbacks and
promise rejection handlers. Existing error messages are preserved.

When `maxOccupationTime` expires while a worker is running, the caller receives
`AsyncLockMaxOccupationTimeError` once, but the worker keeps its lock (or all its
locks for a batch). This preserves the v1.5.0 mutual exclusion boundary: the caller
can clean up in its error callback or `.catch()` handler before calling the
worker's completion callback or settling its returned promise. Only then can
queued tasks start; worker completion does not notify the caller a second time.
A worker that never completes keeps its locks unless `maxExecutionTime` is enabled.

If `maxOccupationTime` expires while waiting, the entry is removed immediately,
freeing `maxPending` capacity without releasing the current holder. If a batch
has only acquired some of its keys, it releases those locks and removes its
waiting entries without running `fn`.

`maxExecutionTime` releases the locks and advances the queues when it expires,
even if `maxOccupationTime` has already notified the caller. It does not cancel
the work in `fn`; stop any ongoing work yourself so it cannot overlap the next
task. Late completion does not release another task's lock or notify the caller
again. Regression coverage is in `test/occupation.js`, `test/batch-abort.js` and
`test/expired-queue.js`.

## Changelog

See [Changelog](./History.md)

## Issues

See [issue tracker](https://github.com/rogierschouten/async-lock/issues).

## License

MIT, see [LICENSE](./LICENSE)
