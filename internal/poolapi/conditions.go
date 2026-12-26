package poolapi

const (
	ConditionReady               = "Ready"
	ConditionRunnerReady         = "RunnerReady"
	ConditionForgejoReady        = "ForgejoReady"
	ConditionInfrastructureReady = "InfrastructureReady"

	ReasonReconciled                  = "Reconciled"
	ReasonProvisioning                = "Provisioning"
	ReasonProvisioningFailed          = "ProvisioningFailed"
	ReasonInvalidSpec                 = "InvalidSpec"
	ReasonDuplicateLabel              = "DuplicateLabel"
	ReasonBuilderUnavailable          = "BuilderUnavailable"
	ReasonNamespaceConflict           = "NamespaceConflict"
	ReasonInsufficientPermissions     = "InsufficientPermissions"
	ReasonStorageProvisioningFailed   = "StorageProvisioningFailed"
	ReasonStorageUpdateFailed         = "StorageUpdateFailed"
	ReasonDraining                    = "Draining"
	ReasonForgejoAuthenticationFailed = "ForgejoAuthenticationFailed"
	ReasonForgejoUnavailable          = "ForgejoUnavailable"
	ReasonRegistrationFailed          = "RegistrationFailed"

	ReasonRunnerUnschedulable    = "RunnerUnschedulable"
	ReasonImagePullBlocked       = "ImagePullBlocked"
	ReasonContainerStartupFailed = "ContainerStartupFailed"
	ReasonContainerRestarting    = "ContainerRestarting"
	ReasonRunnerPending          = "RunnerPending"
)
