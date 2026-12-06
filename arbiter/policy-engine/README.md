# policy-engine

Arbiter module: policy CRUD, versioning, and evaluation logic. Policies are
distributed to Tollgate asynchronously via gRPC streaming — not fetched
per-request.
