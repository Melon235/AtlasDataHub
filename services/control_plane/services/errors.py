"""Authorization and scope errors shared by governance and domain services."""


class AuthorizationDeniedError(Exception):
    pass


class ScopeValidationError(Exception):
    pass
