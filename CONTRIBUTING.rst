============
Contributing
============

Thank you for your interest in contributing.

This document is a guideline. Don't worry about getting everything perfect.
We are happy to work with you on your contribution.

`Upvoting existing issues`_, `reporting new issues`_, or `giving feedback`_
about your experience are the easiest ways to contribute.

We also accept pull requests for changes to the code and to the documentation.
For more information on how to do this, read our `developer guide`_.

If you have any questions, please reach out via any of our `support channels`_.


Upvoting Issues
===============

An easy way to contribute is to upvote existing issues that are relevant to
you. This will give us a better idea what is important for you and other users.

Please avoid content-less ``+1`` comments but instead use the emoji reaction to
upvote with a 👍. This allows people to `sort issues by reaction`_ and doesn't
spam the maintainers.


Reporting Issues
================

Before you report an issue, please `search the existing issues`_ to make sure
someone hasn't already reported it.

When reporting a new issue, include as much detail as possible. For some
CrateDB_ repositories, issue templates have been configured.

For repositories without configured issue templates, include:

- What you did, what happened, and what you expected to happen

- Steps to reproduce the issue

- Which operating system you're using

- Which version of CrateDB you're running

- Logs or stacktraces

  - For example, the ``crash`` CLI client can be started with the ``-v`` option
    to get a stacktrace from the server if a SQL statement resulted in an
    unexpected error


Tell us about your experience
=============================

You don't have to create a detailed bug report or request a new feature to make
a valuable contribution. Giving us feedback about your experience with CrateDB is
incredibly valuable as well. Please `get in touch`_ with us to tell us what you
like and don't like about CrateDB.


Issue assignments
=================

In general, we will not assign issues to community contributors. If you'd like
to work on an issue you can just state it with a comment, so it's visible to
everyone that you have started working on it, but this shouldn't block any other
potential contributor to work on the same issue. If there are multiple pull
requests opened, we will try to choose the one that is in a better shape. The
reasoning behind this approach, is that we have experienced the case that people
get assigned to an issue without any progress for very long time periods, while
"blocking" other potential contributors from working on that issue.

Note: Of course you're always welcome to ask questions on the issue that would
help you to progress with the implementation.


Pull Requests
=============

Before we can accept any pull requests, we need you to agree to our Contributor
License Agreement (CLA). If you are contributing as an individual, you must sign
an Individual Contributor License Agreement (ICLA_). If you are contributing as
an employee of a company and the company wants to allow you to contribute your
work, then the representative of your company must sign a Corporate Contributor
License Agreement (CCLA_).

Note: a CCLA does not remove the need for you to sign you own ICLA as an
individual, to cover both contributions which are owned and those that are not
owned by the company signing the CCLA.


Once that is complete, you should:

- Create an issue on GitHub to let us know that you're working on the issue.

- Use a feature branch and not ``master``.

- Rebase your feature branch onto ``origin/master`` before creating the pull
  request.

- Be descriptive in your PR and commit messages. What is it for? Why is it
  needed? And so on.

- If applicable, run ``./mvnw test && ./blackbox/bin/test`` to check that all
  tests pass.

- Squash related commits.


General Tips
============

What to contribute
------------------

Contributions for small and self-contained changes are always welcome. Examples
for that are typo fixes or small documentation improvements and narrowly scoped
bug fixes with an obvious solution.

For feature contributions a good starting place are issues labelled
"contributions welcome" or "good first issue". If you want to start work on a
feature that has no issue, please create one first to discuss if the feature is
in scope and to clarify potential approaches.

Discuss the design before writing code
--------------------------------------

Small and self-contained changes mentioned in the previous section are examples
where you can go straight to a pull request.

For anything beyond that, please agree on the design with the Core maintainer
team before you start coding. Open an issue (or comment on the existing one)
describing the problem and your proposed approach, and wait for a maintainer to
confirm the direction.

This helps to:

- Make sure the design fits CrateDB's overall architecture and philosophy.

- Avoid conflicts with planned or ongoing work you may not be aware of.

- Save you time by catching problems early, rather than after you've
  written a large pull request that needs significant rework.

If you're unsure whether your change needs a discussion first, or you have any
questions or suggestions, just ask in an issue. We're happy to help!

Meaningful Commit Messages
--------------------------

Please choose a meaningful commit message. The commit message is not only
valuable during the review process, but can be helpful for reasoning about
any changes in the code base. For example, IntelliJ's "Annotate" feature,
brings up the commits which introduced the code in a source file. Without
meaningful commit messages, the commit history does not provide any valuable
information.

The subject of the commit message (i.e. first line) should contain a summary
of the changes. Please use the imperative mood. The subject can be prefixed
with "Test: " or "Docs: " to indicate the changes are not primarily to the main
code base. For example::

    Add DROP VIEW support to the planner and executor
    Test: Fix flakiness of JoinIntegrationTest
    Docs: Include ON CONFLICT clause in INSERT page

See also: https://chris.beams.io/posts/git-commit/


Updating Your Branch
--------------------

If new commits have been added to ``master`` since you created your feature
branch, please do not merge them in to your branch. Instead, rebase your branch::

    $ git fetch origin
    $ git rebase origin/master

This will apply all commits on your feature branch on top of the ``master``
branch. If there are conflicts, they can be resolved with ``git merge``.
After the conflict has been resolved, use ``git rebase --continue`` to
continue the rebase process.


Squashing Minor Commits
-----------------------

Minor commits that only fix typos or rename variables that are related to a
bigger change should be squashed into that commit.

This can be done with the following command::

    $ git rebase -i origin/master

This will open up a text editor where you can annotate your commits.

Generally, you'll want to leave the first commit listed as ``pick``, or
change it to ``reword`` (or ``r`` for short) if you want to change the commit
message. And then, if you want to squash every subsequent commit, you could
mark them all as ``fixup`` (or ``f`` for short).

Once you're done, you can check that it worked by running::

    $ git log

If you're happy with the result, do a **force** push (since you're rewriting history)::

    $ git push -f

See also: http://www.ericbmerritt.com/2011/09/21/commit-hygiene-and-git.html


AI Usage Policy
===============

You may use AI tools to write code for CrateDB. You are responsible for
every line you submit, exactly as if you had typed it yourself:

#. Review the full change before opening a pull request.
#. Understand it well enough to explain and debug it without the tool.
#. Fill in the AI usage line of the pull request template: which tool you
   used, for which parts of the change, and how you tested the result. If in
   doubt, disclose. Autocomplete, formatters and mechanical renames need no
   mention.

Write your own text for other people: bug reports, feature requests, pull
request descriptions, review comments, GitHub discussions and replies to
maintainers. Do not post AI-written text there. Spelling and grammar fixes to
text you wrote are fine.

The rule in `Discuss the design before writing code`_ applies to AI-assisted
changes as it does to any other.

Expect review scrutiny in proportion to how much of a change was generated.
Maintainers may close a pull request without a detailed review if it
duplicates open work or an assigned issue, skips the design discussion for a
larger change, or shows signs of unreviewed AI output: code the author cannot
explain, unrelated rewrites, or comments that narrate the change.

Instructions for AI agents working in this repository are in `AGENTS.md`_.


.. _ICLA: https://app.hellosign.com/s/LP1Ul5Vj
.. _CCLA: https://app.hellosign.com/s/b59e3c0a
.. _developer guide: devs/docs/index.rst
.. _get in touch: https://cratedb.com/contact
.. _giving feedback: https://github.com/crate/crate/blob/master/CONTRIBUTING.rst#tell-us-about-your-experience
.. _reporting new issues: https://github.com/crate/crate/blob/master/CONTRIBUTING.rst#reporting-issues
.. _search the existing issues: https://github.com/search?q=org%3Acrate+is%3Aissue+is%3Aopen
.. _sort issues by reaction: https://github.com/crate/crate/issues?q=is%3Aissue+is%3Aopen+sort%3Areactions-%2B1-desc
.. _support channels: https://cratedb.com/support
.. _Upvoting existing issues: https://github.com/crate/crate/blob/master/CONTRIBUTING.rst#upvoting-issues
.. _AGENTS.md: AGENTS.md
