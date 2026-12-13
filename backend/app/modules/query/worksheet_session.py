"""The notices a LakeSpace worksheet run reports.

The transaction notices are the ones a worksheet run reports when it rolls
back an open transaction (``worksheet.run_worksheet``).
"""

from __future__ import annotations

OPEN_TRANSACTION_ROLLED_BACK = (
    "The run ended with a transaction still open, so LakeSpace rolled it back and kept none "
    "of its changes. End the transaction with COMMIT in the same run to keep them."
)
FAILED_TRANSACTION_ROLLED_BACK = (
    "A statement failed inside a transaction, so LakeSpace rolled the transaction back and "
    "kept none of its changes."
)
ROLLBACK_UNKNOWN = (
    "The run ended with a transaction still open and LakeSpace could not confirm the rollback. "
    "The connection was closed, which ends the transaction on the engine."
)
