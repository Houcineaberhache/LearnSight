
BEGIN;

-- ============================================================
-- LearnSight - ML Performance Dashboard
-- Evaluation: Held-out 2014J
-- Prediction cutoff: Week 8
-- ============================================================


-- ============================================================
-- VIEW 1: Model evaluation metrics
-- ============================================================

CREATE OR REPLACE VIEW vw_ml_model_metrics AS

SELECT
    model_name,
    cutoff_week,
    test_period,
    pr_auc,
    roc_auc,
    precision,
    recall,
    f1,

    tp,
    fp,
    fn,
    tn,

    tp + fp + fn + tn AS evaluated_students,

    (tp + tn)::double precision
        / NULLIF(tp + fp + fn + tn, 0)
        AS accuracy,

    (tp + fn)::double precision
        / NULLIF(tp + fp + fn + tn, 0)
        AS dropout_baseline,

    CASE
        WHEN model_name = 'RandomForest' THEN 1
        ELSE 0
    END AS is_selected_model

FROM gold_ml_metrics

WHERE cutoff_week = 8
    AND test_period = '2014J';


-- ============================================================
-- VIEW 2: Model comparison
-- Transform metrics from wide to long format
-- ============================================================

CREATE OR REPLACE VIEW vw_ml_model_comparison AS

SELECT
    m.model_name,
    m.cutoff_week,
    m.test_period,
    v.metric_name,
    v.metric_value,
    v.metric_order

FROM vw_ml_model_metrics m

CROSS JOIN LATERAL (
    VALUES
        ('PR-AUC',    m.pr_auc,    1),
        ('ROC-AUC',   m.roc_auc,   2),
        ('Precision', m.precision, 3),
        ('Recall',    m.recall,    4),
        ('F1-Score',  m.f1,        5),
        ('Accuracy',  m.accuracy,  6)
) AS v(metric_name, metric_value, metric_order);


-- ============================================================
-- VIEW 3: Confusion matrix
-- Actual outcome vs predicted outcome
-- ============================================================

CREATE OR REPLACE VIEW vw_ml_confusion_matrix AS

SELECT
    m.model_name,
    m.cutoff_week,
    m.test_period,
    v.actual_outcome,
    v.predicted_outcome,
    v.classification,
    v.student_count

FROM vw_ml_model_metrics m

CROSS JOIN LATERAL (
    VALUES
        ('Non-dropout', 'Non-dropout', 'True Negative',  m.tn),
        ('Non-dropout', 'Dropout',     'False Positive', m.fp),
        ('Dropout',     'Non-dropout', 'False Negative', m.fn),
        ('Dropout',     'Dropout',     'True Positive',  m.tp)
) AS v(
    actual_outcome,
    predicted_outcome,
    classification,
    student_count
);


-- ============================================================
-- VIEW 4: Random Forest feature importance
-- ============================================================

CREATE OR REPLACE VIEW vw_ml_feature_importance AS

SELECT
    model_name,
    feature,
    importance,

    CASE feature
        WHEN 'avg_score'
            THEN 'Average Assessment Score'
        WHEN 'n_missed'
            THEN 'Missed Assessments'
        WHEN 'studied_credits'
            THEN 'Studied Credits'
        WHEN 'n_submitted'
            THEN 'Submitted Assessments'
        WHEN 'clicks_last_2w'
            THEN 'Clicks in Last 2 Weeks'
        WHEN 'active_days'
            THEN 'Active Days'
        WHEN 'clicks_trend'
            THEN 'Click Activity Trend'
        WHEN 'weeks_inactive'
            THEN 'Inactive Weeks'
        WHEN 'total_clicks'
            THEN 'Total Clicks'
        WHEN 'num_of_prev_attempts'
            THEN 'Previous Attempts'
        ELSE feature
    END AS feature_label,

    ROW_NUMBER() OVER (
        PARTITION BY model_name
        ORDER BY importance DESC, feature
    ) AS importance_rank

FROM gold_feature_importance

WHERE model_name = 'RandomForest';

COMMIT;
