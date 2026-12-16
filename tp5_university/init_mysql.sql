-- Source system for TP 5. Run with: mysql -u root -p < tp5_university/init_mysql.sql
CREATE DATABASE IF NOT EXISTS src_informatique CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
USE src_informatique;

CREATE TABLE IF NOT EXISTS departements (
    department_code CHAR(3) PRIMARY KEY,
    department_name VARCHAR(120) NOT NULL,
    faculty VARCHAR(120) NOT NULL
);
CREATE TABLE IF NOT EXISTS etudiants (
    student_id VARCHAR(20) PRIMARY KEY,
    last_name VARCHAR(80) NOT NULL,
    first_name VARCHAR(80) NOT NULL,
    birth_date DATE NOT NULL,
    gender CHAR(1),
    department_code CHAR(3) NOT NULL
);
CREATE TABLE IF NOT EXISTS enseignants (
    teacher_code VARCHAR(20) PRIMARY KEY,
    last_name VARCHAR(80) NOT NULL,
    first_name VARCHAR(80) NOT NULL,
    department_code CHAR(3) NOT NULL,
    hire_date DATE NOT NULL
);
CREATE TABLE IF NOT EXISTS modules (
    module_code VARCHAR(20) PRIMARY KEY,
    module_name VARCHAR(120) NOT NULL,
    department_code CHAR(3) NOT NULL,
    credits NUMERIC(4,1) NOT NULL,
    teacher_code VARCHAR(20) NOT NULL
);
CREATE TABLE IF NOT EXISTS notes (
    grade_id INT AUTO_INCREMENT PRIMARY KEY,
    student_id VARCHAR(20) NOT NULL,
    module_code VARCHAR(20) NOT NULL,
    grade DECIMAL(4,2) NOT NULL,
    exam_date DATE NOT NULL,
    academic_year VARCHAR(9) NOT NULL,
    semester VARCHAR(2) NOT NULL,
    session_name VARCHAR(30) NOT NULL,
    UNIQUE KEY uq_note (student_id, module_code, exam_date, session_name)
);
CREATE TABLE IF NOT EXISTS absences (
    absence_id INT AUTO_INCREMENT PRIMARY KEY,
    student_id VARCHAR(20) NOT NULL,
    module_code VARCHAR(20) NOT NULL,
    absence_date DATE NOT NULL,
    hours_absent DECIMAL(5,2) NOT NULL,
    hours_scheduled DECIMAL(5,2) NOT NULL,
    session_name VARCHAR(30) NOT NULL,
    academic_year VARCHAR(9) NOT NULL,
    semester VARCHAR(2) NOT NULL,
    department_code CHAR(3) NOT NULL,
    UNIQUE KEY uq_absence (student_id, module_code, absence_date, session_name)
);
CREATE TABLE IF NOT EXISTS academic_terms (
    academic_year VARCHAR(9) NOT NULL,
    semester VARCHAR(2) NOT NULL,
    start_date DATE NOT NULL,
    end_date DATE NOT NULL,
    PRIMARY KEY (academic_year, semester)
);
CREATE TABLE IF NOT EXISTS sessions (
    session_name VARCHAR(30) PRIMARY KEY,
    session_type VARCHAR(30) NOT NULL
);

INSERT INTO departements VALUES ('INF','Informatique','Sciences et technologies')
ON DUPLICATE KEY UPDATE department_name=VALUES(department_name), faculty=VALUES(faculty);
INSERT INTO etudiants VALUES
('INF001','NDIAYE','Amadou','2004-02-11','M','INF'),
('INF002','DIOP','Lina','2003-07-26','F','INF')
ON DUPLICATE KEY UPDATE last_name=VALUES(last_name), first_name=VALUES(first_name), birth_date=VALUES(birth_date), gender=VALUES(gender), department_code=VALUES(department_code);
INSERT INTO enseignants VALUES
('TINF01','FAYE','Aissatou','INF','2018-09-01'),
('TINF02','SANE','Ousmane','INF','2020-01-15')
ON DUPLICATE KEY UPDATE last_name=VALUES(last_name), first_name=VALUES(first_name), department_code=VALUES(department_code), hire_date=VALUES(hire_date);
INSERT INTO modules VALUES
('INF-M101','Bases de données','INF',3,'TINF01'),
('INF-M102','Réseaux informatiques','INF',2,'TINF02')
ON DUPLICATE KEY UPDATE module_name=VALUES(module_name), department_code=VALUES(department_code), credits=VALUES(credits), teacher_code=VALUES(teacher_code);
INSERT INTO notes (student_id,module_code,grade,exam_date,academic_year,semester,session_name) VALUES
('INF001','INF-M101',12.50,'2025-01-15','2024-2025','S1','Normale'),
('INF001','INF-M102',8.00,'2025-05-20','2024-2025','S1','Normale'),
('INF002','INF-M101',15.00,'2025-01-15','2024-2025','S1','Normale'),
('INF002','INF-M102',11.00,'2025-05-20','2024-2025','S1','Normale')
ON DUPLICATE KEY UPDATE grade=VALUES(grade), academic_year=VALUES(academic_year), semester=VALUES(semester);
INSERT INTO absences (student_id,module_code,absence_date,hours_absent,hours_scheduled,session_name,academic_year,semester,department_code) VALUES
('INF001','INF-M101','2025-02-01',2,10,'Normale','2024-2025','S1','INF'),
('INF002','INF-M102','2025-02-05',1,10,'Normale','2024-2025','S1','INF')
ON DUPLICATE KEY UPDATE hours_absent=VALUES(hours_absent), hours_scheduled=VALUES(hours_scheduled), academic_year=VALUES(academic_year), semester=VALUES(semester), department_code=VALUES(department_code);
INSERT INTO academic_terms VALUES ('2024-2025','S1','2024-09-01','2025-01-31')
ON DUPLICATE KEY UPDATE start_date=VALUES(start_date), end_date=VALUES(end_date);
INSERT INTO sessions VALUES ('Normale','regular')
ON DUPLICATE KEY UPDATE session_type=VALUES(session_type);
