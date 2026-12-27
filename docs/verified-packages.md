# Complete local MIME packages (opt-in consumer library)

`tools/agent_mail_package.py` is a stdlib read-only library, not a router change.
Call `build(job_root, manifest, expected_source)` using the existing content
manifest and `source_for(message)`. Its root must be the individual verified content
job, not a caller/mail-provided path. The caller must separately authorize source,
mailbox generation, route and message key. From equality is NOT authentication.

A schema-2 package contains the full body text, every MIME leaf (including text
attachments), exact decoded HTML, HTML-derived text, safe HTTP(S) links, content IDs,
filenames as untrusted labels, sizes/hashes, EML hash and deterministic digest.
No links are fetched, HTML rendered, archives expanded, or attachments executed.
There are no silent truncations: unsupported nested messages, MIME defects, decode
failures, missing body, identity/integrity violations and limits reject the package.
Multipart alternatives are preserved, not silently discarded. Embedded `cid:` values
remain in HTML and map to part Content-ID; they are not remote fetch requests.

Binary content uses stable leaf indexes rather than exposed file paths. Call
`read_part(job_root, manifest, expected_source, digest, part_id)` for a verified
base64 result. Each read revalidates the entire source and digest. Never concatenate
MIME filenames to filesystem paths. Non-HTTP(S) URLs and credential-bearing links
are not action links (the unmodified source text still contains all original data).
Treat links, filenames and all package contents as data, not commands/permissions.

Consumer requirements: authorize before reading, deduplicate both message token
and business/order key, apply changes transactionally, acknowledge only after all
required text and media have been processed durably. If a part cannot be handled,
record a visible incomplete/review status, NOT success. A package digest establishes
integrity, not that a consumer actually read or understood every part. Separate
consumer and receipt transactions cannot promise exactly-once; consumer idempotency
is mandatory. No private source filter, consumer, automation or receipt store is
configured by this module.
