from django_keephouse import migrations, tables
from django_keephouse.tables import SQL, Column


class Migration(migrations.Migration):
    format = 1
    dependencies = [("shop", "0014_key_type")]
    operations = [
        migrations.RemoveColumn("Sale", "price"),
        migrations.AddColumn("Sale", "price", Column("Float64")),
        migrations.RunSQL("OPTIMIZE TABLE sales", migrations.RunSQL.noop),
    ]
