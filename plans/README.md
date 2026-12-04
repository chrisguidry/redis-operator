# The plans

[`00-design.md`](00-design.md) is the design: why this project exists,
its principles, and its architecture.  It changes only when the
project's purpose, its principles, or its division into parts changes.
Each numbered plan covers one piece of work: the problem, the design,
the reason for each decision, and what the tests showed when the work
ran.  The directory that a plan is in shows its status:

* The Markdown files at the top of `plans/` are the plans that are not
  built yet.
* `completed/` holds the plans that are built.
* `rejected/` holds the plans that were built and then removed, and the
  designs that were considered and not built.  The plan stays as the
  record of what happened and why.
* `open-problems/` holds unresolved bugs and design questions.  Each
  gives the evidence, the possible remedies, and the decision that a
  fix needs.

A plan closes in the commit that builds it.  That commit moves the plan
to `completed/`, dates its header, and states what the tests showed.
It does not wait for a release or for a test that can run only after
the merge.  A follow-up change fixes what those find.

A new plan takes the next number after the highest one that this
directory has ever held, which includes each plan that was deleted.
A number never changes.  An open
problem has no number, because its scope is not settled.
