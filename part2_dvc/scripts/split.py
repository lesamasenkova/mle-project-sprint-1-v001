import pandas as pd
import yaml
from sklearn.model_selection import GroupShuffleSplit
from pathlib import Path

data = pd.read_csv("data/clean.csv")
cfg = yaml.safe_load(Path("params.yaml").read_text())
groups = ("b" + data.building_id.astype("string")).fillna("f" + data.flat_id.astype("string"))
train, test = next(GroupShuffleSplit(n_splits=1, **cfg["split"]).split(data, groups=groups))
assert set(groups.iloc[train]).isdisjoint(groups.iloc[test])
for name, indices in [("train", train), ("test", test)]:
    data.iloc[indices].to_csv(f"data/{name}.csv", index=False)
