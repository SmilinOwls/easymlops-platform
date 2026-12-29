import os

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from feast import FeatureStore
from pydantic import BaseModel

FEATURE_VIEW = "streaming_features"
store = FeatureStore(repo_path=os.getenv("FEAST_REPO_PATH", "."))

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


class FeatureRequest(BaseModel):
    user_id: int = 530834332
    product_id: int = 1005073


@app.post("/features")
async def get_features(request: FeatureRequest):
    # Đọc danh sách từ registry: API lên trước khi `feast apply` chạy, ghi cứng tên sẽ gây lỗi 500
    view = store.get_stream_feature_view(FEATURE_VIEW, allow_registry_cache=True)
    result = await store.get_online_features_async(
        features=[f"{FEATURE_VIEW}:{f.name}" for f in view.features],
        entity_rows=[{"user_id": request.user_id, "product_id": request.product_id}],
    )

    return result.to_dict()


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=8001)
