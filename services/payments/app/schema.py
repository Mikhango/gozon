from pydantic import BaseModel, Field

class TopUpRequest(BaseModel):
    amount: int = Field(ge=1)

class BalanceResponse(BaseModel):
    user_id: str
    balance: int
