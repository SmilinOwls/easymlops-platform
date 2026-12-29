"""Chia tập, mã hóa và chấm điểm. Dùng chung cho Airflow và Ray job; không import Ray/Airflow."""
from datetime import timedelta


def time_split(df, valid_fraction: float, gap: timedelta, time_column: str = "event_timestamp"):
    """Train trên quá khứ, chấm trên phần mới nhất.

    Bỏ khoảng `gap` trước mốc chia: nhãn của các dòng đó nhìn sang thời gian của tập validation.
    """
    cut = df[time_column].quantile(1 - valid_fraction)
    return df[df[time_column] < cut - gap], df[df[time_column] >= cut]


def fit_mappings(train, columns: list) -> dict:
    """Chỉ học từ tập train; giá trị chưa gặp được mã hóa -1, giống lúc serving."""
    return {c: {str(v): i for i, v in enumerate(sorted(train[c].dropna().unique()))} for c in columns}


def _category_key(value) -> str:
    if isinstance(value, float) and value.is_integer():
        value = int(value)
    return str(value)


def encode(df, feature_names: list, mappings: dict):
    """Phải cho cùng kết quả với prepare_features trong src/serving (có test đối chiếu)."""
    out = df[feature_names].copy()
    for name in feature_names:
        if name in mappings:
            out[name] = [mappings[name].get(_category_key(v), -1) for v in out[name]]
            out[name] = out[name].astype("int32")
        else:
            out[name] = out[name].astype("float32")
    return out


def score(booster, features, label) -> dict:
    """AUC và PR-AUC, tính bằng cùng một hàm cho model mới lẫn model đang chạy."""
    import xgboost as xgb

    booster.set_param([("eval_metric", "auc"), ("eval_metric", "aucpr")])
    line = booster.eval(xgb.DMatrix(features, label=label), name="valid")
    values = dict(part.rsplit(":", 1) for part in line.split("\t")[1:])
    return {"auc": float(values["valid-auc"]), "aucpr": float(values["valid-aucpr"])}


def promotion_decision(candidate: dict, champion, positives: int, rules: dict):
    """Trả (promote, lý do). `champion` là None khi chưa có model hoặc không chấm được trên feature hiện tại."""
    if positives < rules["min_valid_positives"]:
        return False, f"validation chỉ có {positives} mẫu dương, cần {rules['min_valid_positives']}"
    if not candidate["auc"] >= rules["min_auc"]:
        return False, f"AUC {candidate['auc']:.4f} < {rules['min_auc']}"
    if champion is None:
        return True, "đạt ngưỡng, không có model đang chạy để so sánh"
    if not candidate["aucpr"] > champion["aucpr"]:
        return False, f"PR-AUC {candidate['aucpr']:.4f} không cao hơn model đang chạy {champion['aucpr']:.4f}"
    return True, f"PR-AUC {candidate['aucpr']:.4f} > model đang chạy {champion['aucpr']:.4f}"
