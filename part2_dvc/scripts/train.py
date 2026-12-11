from pathlib import Path
import joblib
import pandas as pd
import yaml
from sklearn.compose import ColumnTransformer
from sklearn.pipeline import make_pipeline
from sklearn.impute import SimpleImputer
from sklearn.ensemble import RandomForestRegressor
from sklearn.preprocessing import OneHotEncoder

data = pd.read_csv("data/train.csv")
num = ["floor","rooms","total_area","kitchen_area","living_area","build_year","latitude",
       "longitude","ceiling_height","flats_count","floors_total"]
cat = ["building_type_int","studio","is_apartment","has_elevator"]
pre = ColumnTransformer([("numeric", SimpleImputer(strategy="median"), num),
                         ("category", OneHotEncoder(handle_unknown="ignore"), cat)])
params = yaml.safe_load(Path("params.yaml").read_text())["model"]
model = make_pipeline(pre, RandomForestRegressor(**params))
model.fit(data[num+cat], data.price)
Path("models").mkdir(exist_ok=True)
joblib.dump(model, "models/baseline.joblib", compress=3)
