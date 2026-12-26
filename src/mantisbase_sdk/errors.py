class ClientResponseError(Exception):
    def __init__(
        self,
        message: str = "",
        *,
        url: str = "",
        status: int = 0,
        response=None,
        original_error: Exception | None = None,
    ):
        super().__init__(message or f"MantisBase request failed ({status})")
        self.url = url
        self.status = status
        self.response = response
        self.original_error = original_error
