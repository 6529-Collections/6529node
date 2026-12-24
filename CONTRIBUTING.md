# Contributing to 6529 Core Node

Help establish what a node does with a small, predictable input. A reproducible local
test can make an important behavior clear to every implementation.

## Contributing inference

Start with [`internal/db/sqlite_test.go`](internal/db/sqlite_test.go).

### Compare two local storage implementations

Find the same operation in [the Badger tests](internal/db/badger_test.go). Use temporary
stores, one fictional item and a second item as a control. Write down the expected reads
before and after the operation.

If the results differ, first check whether the two backends promise the same behavior.
Provide one reproducible test per store and the first differing result. Keep the node
offline and use no synced data or existing database.

You can give an AI agent this starting prompt.

> Check whether the two stores agree on the result of the same documented operation.
> Identify the relevant source and one counterexample to try. Give me a plan, the
> expected result and what remains unverified. Use only public material. Do not post,
> push or take any live action.

## Share your work

Check existing work for overlap and use one focused pull request. Include the revision,
a small example, how you checked it and any limits. For a larger effort, share one
result before asking people or agents to divide the rest. Review every suggestion
yourself. Sign off your own commits under the [Developer Certificate of
Origin](https://developercertificate.org/). Keep private data and security concerns out
of public reports.
