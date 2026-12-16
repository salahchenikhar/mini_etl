-- Run against dw_universite after loading dimensions and facts.

-- 1) Validation: expect 16 valid fact rows, no note outside 0..20, and no duplicate business keys.
SELECT
    COUNT(*) AS result_rows,
    COUNT(*) FILTER (WHERE note < 0 OR note > 20) AS out_of_range_rows,
    COUNT(*) FILTER (WHERE valide IS DISTINCT FROM (note >= 10)) AS incorrect_pass_flags
FROM dw.fact_resultat;

SELECT etudiant_key, module_key, temps_key, terme_key, session_key, COUNT(*) AS copies
FROM dw.fact_resultat
GROUP BY etudiant_key, module_key, temps_key, terme_key, session_key
HAVING COUNT(*) > 1;

-- 2) Success rate: expected INF 75%, MAT 75%, ECO 50%, GC 75%.
SELECT d.department_code,
       ROUND(100.0 * COUNT(*) FILTER (WHERE f.valide) / NULLIF(COUNT(*), 0), 2) AS success_rate_pct
FROM dw.fact_resultat AS f
JOIN dw.dim_departement AS d USING (departement_key)
GROUP BY d.department_code
ORDER BY d.department_code;

-- 3) Absence rate: sum(hours absent) / sum(hours scheduled).
-- Expected INF 15%, MAT 25%, ECO 10%, GC 30%.
SELECT d.department_code,
       ROUND(100.0 * SUM(a.hours_absent) / NULLIF(SUM(a.hours_scheduled), 0), 2) AS absence_rate_pct
FROM dw.fact_absence AS a
JOIN dw.dim_departement AS d USING (departement_key)
GROUP BY d.department_code
ORDER BY d.department_code;

-- 4) Credit-weighted average per department.
-- Expected INF 12.05, MAT 12.71, ECO 10.95, GC 12.44 (rounded to 2 decimals).
SELECT d.department_code,
       ROUND(SUM(f.note * m.credits) / NULLIF(SUM(m.credits), 0), 2) AS weighted_average
FROM dw.fact_resultat AS f
JOIN dw.dim_departement AS d USING (departement_key)
JOIN dw.dim_module AS m USING (module_key)
GROUP BY d.department_code
ORDER BY d.department_code;

-- 5) Repeat-load check: natural-key counts should remain 16 result facts and 8 absences.
SELECT (SELECT COUNT(*) FROM dw.fact_resultat) AS result_facts,
       (SELECT COUNT(*) FROM dw.fact_absence) AS absence_facts;
