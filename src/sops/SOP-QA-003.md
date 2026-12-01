# SOP-QA-003: Data Integrity (ALCOA+) for Manufacturing Data Systems
> Fictional SOP written for a portfolio project. Not a real company procedure.

## 1. Purpose
Ensures manufacturing and quality data are complete, consistent and accurate throughout their lifecycle, in line with GMP expectations.

## 2. ALCOA+ principles
Data must be Attributable, Legible, Contemporaneous, Original and Accurate, and also Complete, Consistent, Enduring and Available. In the data platform this means: each record keeps its source file and ingestion time; raw data is kept unchanged in the bronze layer; transformations are version-controlled; and rejected records are kept in quarantine rather than deleted.

## 3. Change control
Changes to pipelines, data quality rules, control limits or reports go through a pull request with peer review, automated tests and a recorded approval before deployment to production.

## 4. Audit trail
Table history must be retained so any past version can be reproduced. Outputs produced by AI tools are logged with the question, data queried, sources cited, model used and timestamp, and are treated as drafts until reviewed by a person.
