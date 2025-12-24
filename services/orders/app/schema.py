from pydantic import BaseModel, Field

class CreateOrderRequest(BaseModel):
    amount: int = Field(ge=1)
    description: str | None = None

class OrderResponse(BaseModel):
    id: str
    user_id: str
    amount: int
    description: str | None
    status: str
