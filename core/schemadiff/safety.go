package schemadiff

// Classify assigns Safety, Phase, and Reason to c according to fabriq's
// expand/migrate/contract migration discipline.
func Classify(c Change) Change {
	switch c.Kind {
	case ChangeAddTable:
		c.Safety = SafetySafe
		c.Phase = PhaseExpand
		c.Reason = "additive new table"
	case ChangeDropTable:
		c.Safety = SafetyBreaking
		c.Phase = PhaseContract
		c.Reason = "destructive table drop; ensure nothing reads or writes this table"
	case ChangeAddColumn:
		c.Phase = PhaseExpand
		if c.To != nil && c.To.NotNull && c.To.Default == "" {
			c.Safety = SafetyBreaking
			c.Reason = "adding NOT NULL column without DEFAULT fails on non-empty tables"
		} else {
			c.Safety = SafetySafe
			c.Reason = "additive nullable or defaulted column"
		}
	case ChangeDropColumn:
		c.Safety = SafetyBreaking
		c.Phase = PhaseContract
		c.Reason = "destructive column drop; remove reads/writes before contracting"
	case ChangeAlterType:
		c.Safety = SafetyBreaking
		c.Phase = PhaseMigrate
		c.Reason = "in-place column type change; prefer add-new, backfill, swap, drop"
	case ChangeSetNotNull:
		c.Safety = SafetyWarning
		c.Phase = PhaseContract
		c.Reason = "enforcing NOT NULL requires verifying and backfilling existing NULL rows first"
	case ChangeDropNotNull:
		c.Safety = SafetySafe
		c.Phase = PhaseExpand
		c.Reason = "relaxing NOT NULL constraint is backwards-compatible"
	case ChangeSetDefault:
		c.Safety = SafetySafe
		c.Phase = PhaseExpand
		c.Reason = "setting column DEFAULT is backwards-compatible"
	case ChangeDropDefault:
		c.Safety = SafetyWarning
		c.Phase = PhaseContract
		c.Reason = "dropping DEFAULT may break older writers that omit the column"
	case ChangeAddIndex:
		c.Safety = SafetySafe
		c.Phase = PhaseExpand
		c.Reason = "additive index"
	case ChangeDropIndex:
		c.Safety = SafetyWarning
		c.Phase = PhaseContract
		c.Reason = "dropping index may degrade query latency; confirm unused first"
	case ChangeEnableRLS:
		c.Safety = SafetyWarning
		c.Phase = PhaseExpand
		c.Reason = "enabling RLS restricts row visibility to matching policies"
	case ChangeForceRLS:
		c.Safety = SafetyWarning
		c.Phase = PhaseExpand
		c.Reason = "forcing RLS enforces policies for table owners"
	case ChangeAddRLSPolicy:
		c.Safety = SafetyWarning
		c.Phase = PhaseExpand
		c.Reason = "adding RLS policy changes tenant visibility rules"
	case ChangeDropRLSPolicy:
		c.Safety = SafetyBreaking
		c.Phase = PhaseContract
		c.Reason = "dropping RLS policy weakens or removes tenant isolation"
	}
	return c
}
