-- Control's speed job attributes samples by the payee's hotkey, stable across uid changes (Codex pass 1).
GRANT SELECT (payee_hotkey) ON ledger.settlements TO sn46_control;
