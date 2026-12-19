from fastapi import APIRouter

router = APIRouter(
    prefix="/predictions",
    tags=["AI Predictions"]
)


@router.get("/")
async def get_predictions():
    return {
        "predicted_temperature": 20.5,
        "confidence": 0.94
    }
