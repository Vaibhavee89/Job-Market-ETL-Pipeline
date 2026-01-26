from include.scripts.transform import extract_skills, strip_html


def test_strip_html() -> None:
    assert strip_html("<p>Hello</p>") == "Hello"


def test_extract_skills_basic() -> None:
    skills = extract_skills("We use Python and SQL with Airflow")
    assert "python" in skills
    assert "sql" in skills
    assert "airflow" in skills
