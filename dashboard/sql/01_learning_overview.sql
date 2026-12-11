-- =====================================================
-- LearnSight - Learning Overview
-- Author: Houcine Aberhache
-- Description: Analytical views for Apache Superset
-- =====================================================

-- View 1: Student-level engagement overview
-- Grain: One row per sampled enrollment
-- Population: Original 500-student sample (2014J)

CREATE OR REPLACE VIEW public.vw_learning_students AS

WITH engagement_summary AS (
    SELECT
        code_module,
        code_presentation,
        id_student,

        SUM(total_clicks) AS total_clicks,
        SUM(active_days) AS total_active_days,

        COUNT(DISTINCT week) FILTER (
            WHERE total_clicks > 0
        ) AS active_weeks,

        MIN(week) FILTER (
            WHERE total_clicks > 0
        ) AS first_active_week,

        MAX(week) FILTER (
            WHERE total_clicks > 0
        ) AS last_active_week

    FROM public.gold_weekly_engagement

    GROUP BY
        code_module,
        code_presentation,
        id_student
)

SELECT
    s.code_module,
    s.code_presentation,
    s.id_student,

    -- Student demographics
    d.gender,
    d.region,
    d.age_band,
    d.highest_education,
    d.imd_band,
    d.disability,

    -- Historical academic outcomes
    d.final_result,
    d.is_dropout,

    -- Enrollment information
    d.date_registration,
    d.date_unregistration,
    d.module_presentation_length,

    -- Engagement metrics
    COALESCE(e.total_clicks, 0) AS total_clicks,
    COALESCE(e.total_active_days, 0) AS total_active_days,
    COALESCE(e.active_weeks, 0) AS active_weeks,

    e.first_active_week,
    e.last_active_week,

    -- Engagement status
    CASE
        WHEN COALESCE(e.total_clicks, 0) > 0
            THEN 'Recorded clicks'
        ELSE 'No recorded clicks'
    END AS engagement_status,

    CASE
        WHEN COALESCE(e.total_clicks, 0) > 0
            THEN 1
        ELSE 0
    END AS has_clicks

FROM public.dashboard_sample_2014j s

LEFT JOIN public.gold_student_dim d
    ON s.code_module = d.code_module
    AND s.code_presentation = d.code_presentation
    AND s.id_student = d.id_student

LEFT JOIN engagement_summary e
    ON s.code_module = e.code_module
    AND s.code_presentation = e.code_presentation
    AND s.id_student = e.id_student;


-- =====================================================
-- View 2: Weekly student engagement
-- Grain: One row per sampled enrollment per week
-- Population: Original 500-student sample (2014J)
-- =====================================================

CREATE OR REPLACE VIEW public.vw_learning_weekly AS

WITH observed_bounds AS (
    SELECT
        code_module,
        code_presentation,
        id_student,
        MIN(week) AS first_observed_week,
        MAX(week) AS last_observed_week

    FROM public.gold_weekly_engagement

    GROUP BY
        code_module,
        code_presentation,
        id_student
),

enrollment_bounds AS (
    SELECT
        s.code_module,
        s.code_presentation,
        s.id_student,
        s.date_registration,
        s.date_unregistration,
        s.module_presentation_length,

        FLOOR(
            s.date_registration / 7.0
        )::INTEGER AS registration_week,

        FLOOR(
            LEAST(
                COALESCE(
                    s.date_unregistration,
                    s.module_presentation_length
                ),
                s.module_presentation_length
            ) / 7.0
        )::INTEGER AS enrollment_end_week,

        o.first_observed_week,
        o.last_observed_week

    FROM public.vw_learning_students s

    LEFT JOIN observed_bounds o
        ON s.code_module = o.code_module
        AND s.code_presentation = o.code_presentation
        AND s.id_student = o.id_student
),

student_weeks AS (
    SELECT
        b.*,
        gs.week

    FROM enrollment_bounds b

    CROSS JOIN LATERAL generate_series(
        LEAST(
            b.registration_week,
            b.first_observed_week
        ),
        GREATEST(
            b.enrollment_end_week,
            b.last_observed_week
        )
    ) AS gs(week)
),

weekly_engagement AS (
    SELECT
        w.code_module,
        w.code_presentation,
        w.id_student,
        w.week,

        w.date_registration,
        w.date_unregistration,
        w.registration_week,
        w.enrollment_end_week,

        COALESCE(e.total_clicks, 0) AS total_clicks,
        COALESCE(e.active_days, 0) AS active_days,

        -- Was this week present in the Gold table?
        CASE
            WHEN e.week IS NOT NULL THEN 1
            ELSE 0
        END AS has_observed_record,

        -- Did the student record clicks this week?
        CASE
            WHEN COALESCE(e.total_clicks, 0) > 0
                THEN 1
            ELSE 0
        END AS is_active_week,

        -- Enrollment status during the week
        CASE
            WHEN w.registration_week IS NULL
                OR w.enrollment_end_week IS NULL
                THEN NULL

            WHEN w.week BETWEEN
                w.registration_week
                AND w.enrollment_end_week
                THEN 1

            ELSE 0
        END AS is_enrolled_week,

        -- Weeks starting after recorded withdrawal
        CASE
            WHEN w.date_unregistration IS NOT NULL
                AND w.week * 7 > w.date_unregistration
                THEN 1
            ELSE 0
        END AS is_post_withdrawal_week

    FROM student_weeks w

    LEFT JOIN public.gold_weekly_engagement e
        ON w.code_module = e.code_module
        AND w.code_presentation = e.code_presentation
        AND w.id_student = e.id_student
        AND w.week = e.week
)

SELECT
    *,

    LAG(total_clicks) OVER (
        PARTITION BY
            code_module,
            code_presentation,
            id_student
        ORDER BY week
    ) AS previous_week_clicks,

    total_clicks - LAG(total_clicks) OVER (
        PARTITION BY
            code_module,
            code_presentation,
            id_student
        ORDER BY week
    ) AS clicks_change_vs_prev_week

FROM weekly_engagement;

-- =====================================================
-- View 3: Module-level engagement summary
-- Grain: One row per module and presentation
-- Population: Original 500-student sample (2014J)
-- =====================================================

CREATE OR REPLACE VIEW public.vw_learning_module_summary AS

SELECT
    code_module,
    code_presentation,

    -- Student population
    COUNT(*) AS total_enrollments,

    COUNT(DISTINCT id_student) AS unique_students,

    SUM(has_clicks) AS students_with_clicks,

    COUNT(*) - SUM(has_clicks)
        AS students_without_clicks,

    -- Engagement metrics
    SUM(total_clicks) AS total_clicks,

    ROUND(AVG(total_clicks), 2)
        AS avg_clicks_per_student,

    ROUND(AVG(total_active_days), 2)
        AS avg_active_days,

    ROUND(AVG(active_weeks), 2)
        AS avg_active_weeks,

    ROUND(100.0 * AVG(has_clicks), 2)
        AS engagement_rate,

    -- Historical academic outcomes
    COUNT(*) FILTER (
        WHERE final_result = 'Pass'
    ) AS passed_students,

    COUNT(*) FILTER (
        WHERE final_result = 'Fail'
    ) AS failed_students,

    COUNT(*) FILTER (
        WHERE final_result = 'Distinction'
    ) AS distinction_students,

    COUNT(*) FILTER (
        WHERE final_result = 'Withdrawn'
    ) AS withdrawn_students,

    ROUND(100.0 * AVG(is_dropout), 2)
        AS historical_dropout_rate

FROM public.vw_learning_students

GROUP BY
    code_module,
    code_presentation;

-- =====================================================
-- View 4: Historical academic outcomes
-- Grain: One row per enrollment
-- Population: Full historical OULAD dataset
-- =====================================================

CREATE OR REPLACE VIEW public.vw_learning_historical_outcomes AS

SELECT
    code_module,
    code_presentation,
    id_student,

    -- Demographics
    gender,
    region,
    age_band,
    highest_education,

    COALESCE(imd_band, 'Unknown') AS imd_band,

    disability,

    -- Academic outcomes
    final_result,
    is_dropout,

    CASE
        WHEN final_result IN ('Pass', 'Distinction')
            THEN 1
        ELSE 0
    END AS is_successful,

    CASE
        WHEN final_result = 'Fail'
            THEN 1
        ELSE 0
    END AS is_failed,

    -- Enrollment information
    date_registration,
    date_unregistration,
    module_presentation_length

FROM public.gold_student_dim;