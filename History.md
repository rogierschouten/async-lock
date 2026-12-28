1.6.0
==================
* Expose typed lock errors for invalid usage, timeouts and pending limits, preserving existing messages and queue keys (#69). Preserve native `Error` identity, external subclasses, and non-`new` calls where `Object.setPrototypeOf` is available, with an ES5 fallback. Keep `name`, `message`, `stack` and prototype `constructor` non-enumerable; queue `key` remains enumerable.
* Support loading `lib/index.js` as a browser script with `AsyncLock` and its typed errors exposed globally; add `main`, `browser`, `unpkg`, and `jsdelivr` entry points while retaining CommonJS support (#70).
* Restore ES5 constructor compatibility by removing the `Number.isInteger` dependency while retaining `maxPending` validation.
* Abort partial batch acquisitions on queue limits or timeouts: release acquired locks and remove pending entries before reporting the error, without running the worker. Preserve per-key timer boundaries.
* Release batch keys synchronously when a callback-style worker calls `done` in Promise mode, before adopting its result. Avoid self-deadlock when that result reacquires a held key, without allocating an intermediate promise per key.
* Use iterative queue handover and batch acquisition/release to avoid stack overflows in large synchronous queues, large batches and cross-key release chains (#77 and follow-up fixes), routing ownership by queue identity with bounded inline draining for independent keys and bounded drain storage.
* Preserve queue handover when completion callbacks throw or reacquire the same key (#74). Only released keys advance their queues; a throw before release does not let waiters run. Note: in uncontended callback-mode batch acquisitions, if a callback-style worker throws synchronously before `done` and the completion callback throws again, the second error now propagates to the caller after all locks are released.
* Capture caller `domain` at acquisition time (including explicit no-domain isolation and paired domain stack cleanup when workers or `EventEmitter` listeners throw) so queued workers cannot inherit a releasing holder's domain or reentry permission.
* Reserve the next waiter before completion callbacks and schedule it only after the callback exits so later `skipQueue` submissions cannot overtake it and nested releases cannot start it early. Free its `maxPending` capacity immediately and discard expired or aborted reservations safely.
* Reserve successors for all released batch keys before notifying the caller, replacing per-key reservation interleaved with notification. Preserve `skipQueue` order and pending capacity on normal completion and partial acquisition failure; recover cancelled reservations and remove empty released queues without interrupting other keys' handovers.
* Complete empty batches in callback mode for callback-, value- and promise-returning workers (#75). Propagate completion callback errors from synchronous `acquire()` or asynchronous `done()` unchanged for callback-style workers, without duplicate notification; value- or promise-returning workers retain promise-continuation error propagation.
* Preserve falsy promise rejection reasons for single-key and batch acquisitions (#76).
* Remove expired waiters promptly to free pending capacity without releasing the current holder (#73).
* Honor per-acquisition zero overrides for `timeout`, `maxOccupationTime`, `maxExecutionTime` and `maxPending` (#71).
* Handle empty-string and numeric-zero keys correctly in `isBusy` (#72).
* Correct the occupation-timeout handling from #68: preserve the v1.5.0 mutual exclusion boundary for running single-key and batch workers. `maxOccupationTime` reports an error once and holds locks until worker completion or `maxExecutionTime`; `maxExecutionTime` still releases locks and advances queues after an occupation error. Neither timeout cancels running work, and late completion cannot release the next holder or notify the caller twice.
* Add GitHub Actions CI for Node.js 20, 22 and 24 (#78) and run Mocha through its CLI for Node.js 20/22 compatibility (#79).

1.5.0
==================
* Fix for #64 avoid self-deadlock by deduplicating keys. (thank you Nash Aschenbath)

1.4.0
==================
* add execution timeout (thank you @mottymilshtein)

1.3.2
==================
* Handle errors from user-supplied callback better (Thank you @simeonborko)
* Ensure the array parameter does not get mutated for batch acquire (Thank you @taschmidt)

1.3.1
==================
* Show queue name in errors (thank you @luke-stead-sonocent)

1.3.0
==================
* Add maxOccupationTime option (Thank you @abozaralizadeh and @ThePiz)

1.2.8
==================
* Fix #37 process not set when acquiring lock (Thank you @Philipp91)

1.2.7
==================
DO NOT USE, erroneous publish

1.2.6
==================
* Fix `maxPending = Infinity` no longer allowed  (thank you @coderaiser)

1.2.5
==================
* Allow `maxPending = 0`  (thank you @bmrpatel)
* Upgrade dependencies

1.2.4
==================
* Be robust to lock names that are also Object keys - simpler solution, extra tests.

1.2.3
==================
* Be robust to lock names that are also Object keys.
* Upgrade dependencies

1.2.2
==================
* Fix grunt-env accidentally having become a dependency (#25)

1.2.1
==================
* Remove empty postinstall script (#24)
* Fixed some vulnerable dev dependencies

1.2.0
==================
* ES5 compatibility (#21)

1.1.4
==================
* Fix for #17, update dependencies

1.1.3
==================
* Fix for #14

1.1.1
==================
* Fix result Promise not resolving when locking empty key array

1.1.0 / 2017-10-17
==================
* Add option to add waiters to the front of the queue

1.1.0 / 2017-10-17
==================
* Add option to add waiters to the front of the queue

1.0.0 / 2017-06-29
==================
* Remove dependency on Q by using the global Promise variable by default. Thank you @erikvold (https://github.com/erikvold) for the PR

0.3.10 / 2017-06-27
==================
* Remove dependencies on Q-specific nodify(), try(), and defer() methods so that you can inject e.g. standard ES6 promises using `new AsyncLock({ Promise: Promise })`

0.3.9 / 2016-11-30
==================
* Referred to MIT license in package.json
* Update NPM module dependencies, remove no-longer-maintained blanket code coverage
* Change author to rogierschouten
* Fix invalid JSDoc comments (thanks @JonathanPicques)
* Bugfix: TypeError when locking multiple keys at once

0.3.7-0.3.8
==================
Unknown, previous author did not commit this to Github.

0.3.6 / 2015-09-07
==================
* Performance improvement

0.3.5 / 2015-06-15
==================
* Performance improvement

0.3.4 / 2015-06-09
==================
* Bug fix

0.3.3 / 2015-05-19
==================
* Bug fix

0.3.2 / 2015-05-08
==================
* Set default timeout to never

0.3.1 / 2015-04-15
==================
* Use your own promise

0.3.0 / 2015-03-06
==================
* Domain reentrant

0.2.0 / 2015-02-21
==================
* Support promise mode
* Pending task limit

0.1.0 / 2015-01-13
==================
* Initial version
