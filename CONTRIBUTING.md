# Contributing

We welcome researchers, developers, students and anyone interested in formal verification. You can start with a documentation fix, a counterexample, an independent evaluation or a proof. No USC affiliation or prior open-source experience is required.

## How to contribute

Browse the [open issues](https://github.com/ANRGUSC/kafka-envoy-mc/issues) or explore the project. For a small, self-contained improvement, fork the repository and submit a pull request directly. For substantial changes, please open an issue first so we can discuss the approach and avoid duplicating work.

Bug reports, comparisons with other tools and suggestions for improvement are welcome.

## AI-assisted contributions

**We explicitly welcome AI-assisted development.** We are interested in how AI can help people build reliable software and formal verification tools. You are welcome to use coding agents, language models and automated proof generators. You are responsible for what you submit.

- Review and understand the changes before submitting them.
- Be prepared to explain your approach and respond to review comments.
- Run the relevant tests and checks.
- Disclose significant limitations and unresolved issues.
- Avoid submitting large volumes of speculative or unreviewed AI-generated changes.

We evaluate contributions on technical merit regardless of how they were produced.

## Formal verification and proof integrity

Where applicable, please follow these principles.

- Preserve or strengthen existing correctness guarantees.
- Discuss and justify any new unproved assumptions, proof placeholders or trusted shortcuts before introducing them.
- Avoid weakening conclusions, strengthening preconditions or narrowing the specification simply to make a proof easier.
- Distinguish fully proved results from conditional proofs, bounded model-checking results and empirical validation.
- Document changes to the trusted computing base or underlying semantics.
- Include a counterexample or regression test when correcting an error.

We particularly welcome reports of gaps between claimed and actual guarantees, including mistakes in the specifications themselves.

## Pull request guidelines

Address one coherent problem per pull request. Explain the motivation and solution, describe how you tested or verified the changes, and identify any changes to assumptions, guarantees or supported functionality. Update the relevant documentation.

Please submit unrelated improvements separately. Small, focused changes are easier to review and merge.

## Benchmarks and reproducibility

For experimental results or performance improvements, provide reproducible instructions, environment details and a comparison with the existing implementation. Preserve benchmarks and evaluation methods unless you explain why they need to change. Respect any separation between development and held-out evaluation data.

Report failures and limitations alongside successes. Negative results and independent reproductions are welcome.

## Review and acceptance

This project is part of an active research program at the [Autonomous Networks Research Group (ANRG)](https://anrg.usc.edu/) at the University of Southern California.

We appreciate thoughtful contributions. Maintainer availability varies, and we cannot guarantee review timelines or acceptance. We may request changes, suggest splitting a submission or close pull requests that are out of scope, insufficiently validated or disproportionately difficult to review.

## Licensing

By submitting a contribution, you agree that it may be distributed under the repository’s existing license. Please ensure you have the right to contribute any code, data or other material you submit.

## Where to start

Add a short retry scenario. Specify when the connection changes, what the broker observes and what the client sees. Compare the model trace with an independently reproduced run.
