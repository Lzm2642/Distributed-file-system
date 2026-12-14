"""Client package: CLI plus the client-side RPC service.

The client runs its own small RPC server so the MDS can push cache
invalidation notifications to it (implemented in D11).
"""
