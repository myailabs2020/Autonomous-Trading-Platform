class RiskReconciler:
    async def reconcile_pending_locks(self):
        """
        Runs every 10s.
        1. Scan 'risk:pending:*' keys.
        2. Extract Correlation IDs (if stored in metadata).
        3. Ask OMS: "Do you know about this Order?"
        4. If OMS says "No" and lock is > 5s old -> Force Release.
        """
        pass