from pathlib import Path
import json
import joblib
import numpy as np
import pandas as pd
from sklearn.metrics import mean_absolute_error, mean_squared_error

train = pd.read_csv("data/train.csv")
test = pd.read_csv("data/test.csv")
model = joblib.load("models/baseline.joblib")
pred = model.predict(test[list(model.feature_names_in_)])
metrics = dict(train_rows=len(train), test_rows=len(test),
               mae=mean_absolute_error(test.price, pred),
               rmse=float(np.sqrt(mean_squared_error(test.price, pred))),
               median_mae=mean_absolute_error(test.price, np.repeat(train.price.median(), len(test))))
Path("metrics.json").write_text(json.dumps(metrics, indent=2) + "\n")
