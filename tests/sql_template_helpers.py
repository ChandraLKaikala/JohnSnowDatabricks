"""Read disabled query examples for static checks or generated-view tests only."""


def retained_sql_template(text):
    """Require a single fully commented block; never execute the returned SQL live."""
    start = "-- BEGIN_AUTHORIZED_TEMPLATE"
    end = "-- END_AUTHORIZED_TEMPLATE"
    assert text.count(start) == text.count(end) == 1
    block = text.split(start, 1)[1].split(end, 1)[0].strip("\n")
    lines = block.splitlines()
    assert lines and all(line.startswith("-- ") or line == "--" for line in lines)
    return "\n".join(line[3:] if line.startswith("-- ") else "" for line in lines)
