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

For production, pin the CDN URL to an exact published version that includes
browser-script support, using `async-lock@<version>/lib/index.js` in place of
`async-lock/lib/index.js`. This support is currently unreleased; use a local copy
of `lib/index.js` until a release includes it.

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

In Promise mode, `return new Error(...)` resolves successfully with the error
object as its value. To fail the acquisition, `throw` the error or return a
rejected promise. For a callback-style worker, pass the error to `done(err)`.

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

For an empty key array and a callback-style worker, an error thrown by the
completion callback propagates unchanged from synchronous `acquire()` or
asynchronous `done()`. Worker errors before `done()` reach the callback once;
duplicate completion and worker errors after `done()` returns normally are
ignored. For value- or promise-returning workers, completion callback errors
reject an internal promise continuation that callback-mode `acquire()` does not
return.

Batch acquisition, release and queue handover use iterative loops to avoid stack
overflows in large batches, synchronous queues and cross-key releases. A
completion callback that throws does not block handover of a released key;
a throw before release does not advance that key's queue. Consistent key order
and the configured queue and time limits still apply.

In Promise mode, a callback-style worker's `done(err, value)` releases the held
keys synchronously before the returned batch promise adopts `value`. This lets
`done(null, lock.acquire(firstKey, nextWorker))` complete without holding
`firstKey` while awaiting the result.
Returning that acquisition from a promise-style worker waits for it before
releasing the keys and can deadlock. Batches use one result promise, without a
promise per key, and preserve falsy rejection reasons with native promises, Q
and Bluebird.

Timers apply separately to each key: `timeout` covers waiting for that key,
`maxOccupationTime` covers waiting and holding it, and `maxExecutionTime` starts
when it is acquired, including time spent waiting for later keys. If any timer
or `maxPending` prevents the batch from starting `fn`, it releases acquired locks
and removes pending entries before reporting the error. The worker does not run.
After `fn` starts, the timeout rules below apply to all held keys.

## Domain reentrant lock

Lock is reentrant in the same domain. With `domainReentrant: true`, each acquisition
captures its caller's domain when submitted, including an explicit no-domain
state. A queued worker runs in that captured domain. A worker submitted outside
any domain runs without inheriting the releasing holder's domain or reentry
permission; the releasing context is restored even if the worker's completion
callback throws.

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
var lock = new AsyncLock({Promise: require('q').Promise}); // Q

// Add a task to the front of the queue waiting for a given lock
lock.acquire(key, fn1, cb); // runs immediately
lock.acquire(key, fn2, cb); // added to queue
lock.acquire(key, priorityFn, cb, {skipQueue: true}); // jumps queue and runs before fn2
```

Handover reserves the next waiter before invoking the released holder's completion
callback, but schedules it only after that callback exits. Releasing another key
inside the callback cannot start this reserved worker early or receive its thrown
completion error. The reserved task no longer counts toward `maxPending`. A `skipQueue`
task submitted in that callback or after `done()` returns can overtake other
waiters, but cannot overtake the reserved task. Expired or aborted reservations
are discarded and handover continues. Synchronous handover runs nested independent
releases inline up to a bounded depth (16); deeper chains and same-queue handovers
defer execution to the active iterative drain loop, so a reserved successor may
still be pending execution until that loop resumes.

Batch completion cleans up all layers and reserves a successor for every released
queue before notifying the caller once. Queue handover waits until that notification
returns, including when a reservation expires or another batch cancels it during
the callback. Released queues then advance in key order, or are removed if empty.
A successor's exception does not block the other keys: the caller's callback error
takes precedence, otherwise the first handover error is propagated. Regression
tests in `test/batch-abort.js` cover normal completion, synchronous acquisition
failure and timeout aborts, including `skipQueue`, pending capacity and expired
reservations. Running batches retain the `maxOccupationTime` behavior described below.

Consumed drain entries are cleared before execution. The consumed prefix is
removed every 1024 entries or when empty, so long synchronous handover chains do
not retain all previously executed workers. Regression tests in
`test/domain-handover.js` cover nested releases, error attribution and domain
transitions; `test/queue-stack.js` checks 30,000 handovers with `maxPending: 1`.

Apart from the domain handling above, queued workers start in the asynchronous
context active when the previous holder completes, which can differ from the caller's context.
If you rely on `AsyncLocalStorage` for request tracing or log redaction, a
temporary workaround is to wrap the worker with `AsyncResource.bind(fn)` from
`async_hooks` in the caller's context, before passing it to `acquire` (and wrap
any completion callback `cb` with `AsyncResource.bind(cb)` as well if it reads
from `AsyncLocalStorage`). Preserve
the original `fn.length` in any wrapper: exactly one parameter selects a
callback-style worker; other arities select a value- or promise-returning worker.

## Recognising lock errors

Errors raised by the lock inherit from `AsyncLock.AsyncLockError` and `Error`.
Worker failures passed to `done(err)`, thrown, or used to reject a returned
promise are passed through unchanged:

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
`AsyncLockMaxOccupationTimeError` once. The worker keeps all its locks until it
completes or `maxExecutionTime` expires, preserving the v1.5.0 mutual exclusion
boundary. The caller can clean up in its error callback or `.catch()` before
completing the worker. A worker that never completes keeps its locks unless
`maxExecutionTime` is enabled.

If `maxOccupationTime` expires while waiting, the entry is removed immediately,
freeing `maxPending` capacity without releasing the current holder. Batches that
have not started `fn` release partially acquired locks as described above.

`maxExecutionTime` releases the locks and advances the queues when it expires,
even if `maxOccupationTime` has already notified the caller. Neither timeout
cancels work already running in `fn`; stop that work yourself to prevent overlap
after an execution timeout. Late completion does not release another task's lock
or notify the caller again.

## Changelog

See [Changelog](./History.md)

## Issues

See [issue tracker](https://github.com/rogierschouten/async-lock/issues).

## License

MIT, see [LICENSE](./LICENSE)
