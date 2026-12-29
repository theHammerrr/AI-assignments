# ShopIL — מטלה 1

חלקים א׳ וב׳ במטלת מערכות בינה מלאכותית. ההרצה מקומית עם Python 3.13. קובצי הנתונים לדוגמה כלולים במאגר. מסדי הנתונים ודוחות הבדיקות נוצרים בהרצה.

## חלק א׳ — טעינה, ניקוי ומדדים

מתוך תיקיית assignment1 ב־Bash עם make מותקן

```bash
python3.13 -m venv .venv
source .venv/bin/activate
python -m pip install -r etl/requirements-core.txt
make -C etl batch
make -C etl batch
```

ההרצה השנייה בודקת שאין הכפלה של נתונים. [פירוט המימוש והתוצאות](etl/README.md)

## חלק ב׳ — עיבוד הזמנות וביקורות בזמן אמת

מתוך תיקיית assignment1 עם Python 3.13

```bash
cd streaming
export PYTHONPATH="$PWD/src"
python run_stream.py live
python run_stream.py microbatch
python verify_stream.py
```

[הסבר על המנוע, הבדיקות ותוצאות הניסויים](streaming/PART_B.md)
