select * from (
    values
        ('EUR', 'Euro', '€'),
        ('HUF', 'Hungarian forint', 'Ft'),
        ('USD', 'US dollar', '$'),
        ('GOLD', 'WoW gold', 'g')
) as currencies (currency_code, currency_name, symbol)
