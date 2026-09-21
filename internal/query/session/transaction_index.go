package session

import (
	"context"
	"errors"

	"z.gfire.dev/supersql/internal/controlplane/schema"
	"z.gfire.dev/supersql/internal/dataplane/storage"
	"z.gfire.dev/supersql/internal/model"
)

var errSessionIndexPending = &model.Error{Code: "55000", Message: "schema intent ownership requires resolution"}

// SubmitIndex commits an autocommit intent, not the index build. The SQL caller
// subsequently waits through the database scheduler. Cancellation of that wait
// cannot cancel the durable job. A returned ID with an error is not commit proof;
// unresolved ownership remains in this session until Resolve and Close succeed.
func (transactions *Transactions) SubmitIndex(ctx context.Context, lifecycle *schema.IndexLifecycle, options schema.IndexSubmissionOptions) (schema.JobID, error) {
	operation, finish, err := transactions.enter(ctx)
	if err != nil {
		return 0, err
	}
	defer finish()
	if err := transactions.indexAutocommit(); err != nil {
		return 0, err
	}
	return transactions.submitIndex(operation, lifecycle, options)
}

func (transactions *Transactions) indexAutocommit() error {
	if transactions.active {
		if err := transactions.ordinary(); err != nil {
			return err
		}
		return transactions.fail(settingError("25001", "online schema changes cannot run inside a transaction block"))
	}
	if transactions.settings.InTransaction() {
		return transactions.abortPair(errSessionTransactionState)
	}
	staged := *transactions.settings
	if err := staged.Begin(BeginOptions{}); err != nil {
		return err
	}
	if staged.TransactionPolicy().ReadOnly {
		return settingError("25006", "cannot create an index in a read-only transaction")
	}
	return nil
}

func (transactions *Transactions) submitIndex(ctx context.Context, lifecycle *schema.IndexLifecycle, options schema.IndexSubmissionOptions) (schema.JobID, error) {
	options.Manager = transactions.manager
	options.Transaction = transactions.options
	resources := transactions.settings.Resources()
	if resources.EffectiveMaintenanceMemoryBytes <= 0 {
		return 0, settingError("53200", "concurrent index build has no maintenance memory")
	}
	options.Transaction.MemoryBytes = min(options.Transaction.MemoryBytes, uint64(resources.EffectiveMaintenanceMemoryBytes))
	if resources.EffectiveTempFileBytes <= 0 {
		options.Transaction.SpillBytes = 0
		options.Transaction.DisableSpill = true
	} else {
		options.Transaction.SpillBytes = min(options.Transaction.SpillBytes, uint64(resources.EffectiveTempFileBytes))
	}
	submission, err := lifecycle.SubmitIntent(ctx, options)
	if submission == nil {
		return 0, sessionTransactionError(err)
	}
	transactions.indexSubmission = submission
	id := submission.ID()
	err = errors.Join(err, transactions.closeIndex(context.WithoutCancel(ctx)))
	return id, sessionTransactionError(err)
}

func (transactions *Transactions) submitDefined(ctx context.Context, lifecycle *schema.IndexLifecycle, options schema.DefinedSubmissionOptions) (schema.JobID, error) {
	options.Manager = transactions.manager
	options.Transaction = transactions.options
	resources := transactions.settings.Resources()
	if resources.EffectiveMaintenanceMemoryBytes <= 0 {
		return 0, settingError("53200", "online schema change has no maintenance memory")
	}
	options.Transaction.MemoryBytes = min(options.Transaction.MemoryBytes, uint64(resources.EffectiveMaintenanceMemoryBytes))
	if resources.EffectiveTempFileBytes <= 0 {
		options.Transaction.SpillBytes = 0
		options.Transaction.DisableSpill = true
	} else {
		options.Transaction.SpillBytes = min(options.Transaction.SpillBytes, uint64(resources.EffectiveTempFileBytes))
	}
	submission, err := lifecycle.SubmitDefinedIntent(ctx, options)
	if submission == nil {
		return 0, sessionTransactionError(err)
	}
	transactions.indexSubmission = submission
	id := submission.ID()
	err = errors.Join(err, transactions.closeIndex(context.WithoutCancel(ctx)))
	return id, sessionTransactionError(err)
}

func (transactions *Transactions) resolveIndex(ctx context.Context) (storage.CommitResolution, error) {
	resolution, err := transactions.indexSubmission.Resolve(ctx)
	if resolution.State == storage.CommitUnknown {
		return resolution, errors.Join(storage.ErrCommitIndeterminate, err)
	}
	err = errors.Join(err, transactions.closeIndex(context.WithoutCancel(ctx)))
	return resolution, err
}

func (transactions *Transactions) closeIndex(ctx context.Context) error {
	if transactions.indexSubmission == nil {
		return nil
	}
	if err := transactions.indexSubmission.Close(ctx); err != nil {
		return err
	}
	transactions.indexSubmission = nil
	return nil
}
