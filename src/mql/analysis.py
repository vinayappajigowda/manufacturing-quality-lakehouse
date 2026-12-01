"""Statistical root-cause analysis: which sensors separate failing from passing runs?

Three complementary views, combined into one ranking:
  1. Effect size   - standardised mean difference (Cohen's d) between fail and pass
  2. Significance  - Mann-Whitney U test p-value (no normality assumption), with
                     Benjamini-Hochberg correction for testing ~590 sensors at once
  3. Model-based   - permutation importance from a class-balanced random forest,
                     validated with stratified cross-validation (ROC AUC)
"""
from __future__ import annotations

import numpy as np
import pandas as pd
from scipy.stats import mannwhitneyu
from sklearn.ensemble import RandomForestClassifier
from sklearn.impute import SimpleImputer
from sklearn.inspection import permutation_importance
from sklearn.model_selection import StratifiedKFold, cross_val_score, train_test_split
from sklearn.pipeline import make_pipeline


def benjamini_hochberg(p: np.ndarray) -> np.ndarray:
    p = np.asarray(p, dtype=float)
    n = len(p)
    order = np.argsort(p)
    ranked = p[order] * n / np.arange(1, n + 1)
    q = np.minimum.accumulate(ranked[::-1])[::-1]
    out = np.empty(n)
    out[order] = np.clip(q, 0, 1)
    return out


def univariate_stats(wide: pd.DataFrame, is_fail: pd.Series, min_coverage: float = 0.5) -> pd.DataFrame:
    rows = []
    for sensor in wide.columns:
        x = wide[sensor]
        sd = x.std(skipna=True)
        if x.notna().mean() < min_coverage or not sd or np.isnan(sd):
            continue
        f, p_ = x[is_fail].dropna(), x[~is_fail].dropna()
        if len(f) < 3 or len(p_) < 3:
            continue
        pooled = np.sqrt((f.var() + p_.var()) / 2) or np.nan
        d = (f.mean() - p_.mean()) / pooled
        pval = mannwhitneyu(f, p_, alternative="two-sided").pvalue
        rows.append({"sensor_id": sensor, "mean_fail": f.mean(), "mean_pass": p_.mean(), "cohens_d": d, "p_value": pval})
    out = pd.DataFrame(rows)
    if not out.empty:
        out["q_value"] = benjamini_hochberg(out["p_value"].to_numpy())
    return out


def model_importance(wide: pd.DataFrame, is_fail: pd.Series, seed: int = 42, n_estimators: int = 300,
                     n_repeats: int = 10) -> tuple[pd.DataFrame, float]:
    model = make_pipeline(
        SimpleImputer(strategy="median"),
        RandomForestClassifier(n_estimators=n_estimators, class_weight="balanced", min_samples_leaf=3, random_state=seed, n_jobs=-1),
    )
    y = is_fail.astype(int).to_numpy()
    cv = StratifiedKFold(n_splits=5, shuffle=True, random_state=seed)
    auc = float(cross_val_score(model, wide, y, cv=cv, scoring="roc_auc").mean())
    x_tr, x_te, y_tr, y_te = train_test_split(wide, y, test_size=0.3, stratify=y, random_state=seed)
    model.fit(x_tr, y_tr)
    imp = permutation_importance(model, x_te, y_te, scoring="roc_auc", n_repeats=n_repeats, random_state=seed, n_jobs=-1)
    return pd.DataFrame({"sensor_id": wide.columns, "perm_importance": imp.importances_mean}), auc


def rank_sensors(wide: pd.DataFrame, is_fail: pd.Series, top_n: int = 25, **model_kwargs) -> tuple[pd.DataFrame, dict]:
    """Return the top sensors linked to failure plus summary metrics for the README."""
    is_fail = is_fail.astype(bool).reset_index(drop=True)
    wide = wide.reset_index(drop=True)
    stats = univariate_stats(wide, is_fail)
    usable = stats["sensor_id"].tolist()
    imp, auc = model_importance(wide[usable], is_fail, **model_kwargs)
    df = stats.merge(imp, on="sensor_id")
    # Rank-average of the three views (lower = more linked to failure)
    df["rank_effect"] = df["cohens_d"].abs().rank(ascending=False)
    df["rank_signif"] = df["p_value"].rank(ascending=True)
    df["rank_model"] = df["perm_importance"].rank(ascending=False)
    df["combined_rank"] = df[["rank_effect", "rank_signif", "rank_model"]].mean(axis=1)
    df = df.sort_values("combined_rank").head(top_n).reset_index(drop=True)
    df.insert(0, "position", range(1, len(df) + 1))
    summary = {
        "sensors_tested": int(len(stats)),
        "significant_q_lt_0_05": int((stats["q_value"] < 0.05).sum()),
        "cv_roc_auc": round(auc, 3),
        "n_runs": int(len(wide)),
        "n_failed": int(is_fail.sum()),
    }
    return df, summary
