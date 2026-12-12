
BEGIN;

-- ============================================================
-- LearnSight - Risk Monitoring
-- Presentation: 2014J
-- Prediction cutoff: Week 8 (day 56)
-- ============================================================


-- ============================================================
-- VIEW 1: Student-level risk monitoring
-- Grain: one row per sampled student enrollment
-- ============================================================

CREATE OR REPLACE VIEW vw_risk_students AS

SELECT
    s.code_module,
    s.code_presentation,
    s.id_student,

    d.gender,
    d.age_band,
    d.region,
    d.highest_education,
    d.imd_band,
    d.disability,
    d.date_registration,
    d.date_unregistration,

    8 AS cutoff_week,
    p.risk_score,
    p.risk_group,
    p.model_name,
    p.scored_on,

    CASE
        WHEN p.risk_group = 1 THEN 'High'
        WHEN p.risk_group IN (2, 3) THEN 'Medium'
        WHEN p.risk_group IN (4, 5) THEN 'Low'
        ELSE 'Unscored'
    END AS risk_level,

    CASE
        WHEN p.id_student IS NOT NULL THEN 1
        ELSE 0
    END AS is_scored,

    CASE
        WHEN p.id_student IS NOT NULL THEN 'Scored'
        ELSE 'Unscored'
    END AS prediction_status,

    CASE
        WHEN p.id_student IS NOT NULL
            THEN 'Prediction available'
        WHEN d.date_registration IS NULL
            THEN 'Missing registration date'
        WHEN d.date_registration > 56
            THEN 'Registered after cutoff'
        WHEN d.date_unregistration <= 56
            THEN 'Withdrawn by cutoff'
        ELSE 'Other exclusion reason'
    END AS scoring_reason

FROM dashboard_sample_2014j s

JOIN gold_student_dim d
    USING (code_module, code_presentation, id_student)

LEFT JOIN gold_risk_predictions p
    ON s.code_module = p.code_module
    AND s.code_presentation = p.code_presentation
    AND s.id_student = p.id_student
    AND p.cutoff_week = 8

WHERE s.code_presentation = '2014J';


-- ============================================================
-- VIEW 2: Risk summary by course module
-- Grain: one row per module and presentation
-- ============================================================

CREATE OR REPLACE VIEW vw_risk_module_summary AS

SELECT
    code_module,
    code_presentation,

    COUNT(*) AS sampled_students,

    COUNT(*) FILTER (
        WHERE is_scored = 1
    ) AS scored_students,

    COUNT(*) FILTER (
        WHERE is_scored = 0
    ) AS unscored_students,

    COUNT(*) FILTER (
        WHERE risk_level = 'High'
    ) AS high_risk_students,

    COUNT(*) FILTER (
        WHERE risk_level = 'Medium'
    ) AS medium_risk_students,

    COUNT(*) FILTER (
        WHERE risk_level = 'Low'
    ) AS low_risk_students,

    ROUND(AVG(risk_score)::numeric, 4)
        AS avg_risk_score,

    ROUND(
        100.0 * SUM(is_scored) / NULLIF(COUNT(*), 0),
        2
    ) AS prediction_coverage_pct,

    ROUND(
        100.0 * COUNT(*) FILTER (
            WHERE risk_level = 'High'
        ) / NULLIF(SUM(is_scored), 0),
        2
    ) AS high_risk_pct,

    ROUND(
        100.0 * COUNT(*) FILTER (
            WHERE risk_level = 'Medium'
        ) / NULLIF(SUM(is_scored), 0),
        2
    ) AS medium_risk_pct,

    ROUND(
        100.0 * COUNT(*) FILTER (
            WHERE risk_level = 'Low'
        ) / NULLIF(SUM(is_scored), 0),
        2
    ) AS low_risk_pct

FROM vw_risk_students

GROUP BY
    code_module,
    code_presentation;


-- ============================================================
-- VIEW 3: Pre-cutoff engagement of scored students
-- Grain: one row per scored student enrollment
-- Only completed course weeks 0 through 7
-- ============================================================

CREATE OR REPLACE VIEW vw_risk_week8_engagement AS

WITH engagement AS (

    SELECT
        code_module,
        code_presentation,
        id_student,

        SUM(total_clicks) AS total_clicks_before_cutoff,

        SUM(active_days) AS active_days_before_cutoff,

        COUNT(DISTINCT week) FILTER (
            WHERE total_clicks > 0
        ) AS active_weeks,

        SUM(total_clicks) FILTER (
            WHERE week IN (6, 7)
        ) AS clicks_last_2_weeks,

        SUM(total_clicks) FILTER (
            WHERE week IN (4, 5)
        ) AS clicks_previous_2_weeks

    FROM gold_weekly_engagement

    WHERE code_presentation = '2014J'
        AND week BETWEEN 0 AND 7

    GROUP BY
        code_module,
        code_presentation,
        id_student
)

SELECT
    r.code_module,
    r.code_presentation,
    r.id_student,
    r.gender,
    r.age_band,
    r.highest_education,
    r.risk_score,
    r.risk_group,
    r.risk_level,

    COALESCE(e.total_clicks_before_cutoff, 0)
        AS total_clicks_before_cutoff,

    COALESCE(e.active_days_before_cutoff, 0)
        AS active_days_before_cutoff,

    COALESCE(e.active_weeks, 0)
        AS active_weeks,

    COALESCE(e.clicks_last_2_weeks, 0)
        AS clicks_last_2_weeks,

    COALESCE(e.clicks_previous_2_weeks, 0)
        AS clicks_previous_2_weeks,

    COALESCE(e.clicks_last_2_weeks, 0)
        - COALESCE(e.clicks_previous_2_weeks, 0)
        AS recent_clicks_change,

    CASE
        WHEN COALESCE(e.total_clicks_before_cutoff, 0) > 0
            THEN 1
        ELSE 0
    END AS has_recorded_clicks

FROM vw_risk_students r

LEFT JOIN engagement e
    USING (code_module, code_presentation, id_student)

WHERE r.is_scored = 1;


-- ============================================================
-- VIEW 4: Retrospective risk ranking validation
-- Population: full held-out 2014J predictions
-- Actual outcomes are used for evaluation only
-- ============================================================

CREATE OR REPLACE VIEW vw_risk_model_validation AS

SELECT
    p.code_module,
    p.code_presentation,
    p.id_student,
    p.cutoff_week,
    p.model_name,
    p.risk_score,
    p.risk_group,

    CASE
        WHEN p.risk_group = 1 THEN 'High'
        WHEN p.risk_group IN (2, 3) THEN 'Medium'
        WHEN p.risk_group IN (4, 5) THEN 'Low'
    END AS risk_level,

    d.final_result,
    d.is_dropout AS actual_dropout

FROM gold_risk_predictions p

JOIN gold_student_dim d
    USING (code_module, code_presentation, id_student)

WHERE p.code_presentation = '2014J'
    AND p.cutoff_week = 8;

COMMIT;
