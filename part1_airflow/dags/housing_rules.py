import pandas as pd

def clean(frame):
    df = frame.drop_duplicates().dropna(subset=["flat_id", "price", "total_area"]).copy()
    df = df.loc[df.price.gt(0) & df.total_area.gt(0)].copy()
    if df.flat_id.duplicated().any():
        raise ValueError("Conflicting flat IDs after exact duplicate removal. Inspect the join.")
    for col in ["kitchen_area", "living_area"]:
        df.loc[df[col].lt(0) | df[col].gt(df.total_area), col] = None
    for col in ["floors_total", "ceiling_height"]:
        df.loc[df[col].le(0), col] = None
    df.loc[df.floor.gt(df.floors_total), "floor"] = None
    df.loc[df.rooms.lt(0), "rooms"] = None
    for col, limit in [("latitude", 90), ("longitude", 180)]:
        df.loc[df[col].abs().gt(limit), col] = None
    return df
