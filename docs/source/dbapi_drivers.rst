Using Other DBAPI Drivers
=========================

:class:`locopy.Database` works with any driver that follows the
`PEP 249 <https://peps.python.org/pep-0249/>`_ (DBAPI 2.0) specification. Any keyword arguments
you pass to ``Database`` are handed straight to the driver's ``connect()`` function, so there is
no locopy-specific connector to install.

.. code-block:: python

    import locopy

    with locopy.Database(dbapi=driver_module, **connection_kwargs) as db:
        db.execute("SELECT ...")
        df = db.to_dataframe()

The sections below cover the behavior that differs between drivers. IBM Db2 is used as a worked
example at the end of the page.


Things to know when using a driver
----------------------------------

Placeholder style varies by driver
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

locopy passes ``params`` to the driver unchanged, so you must use the placeholder style the
driver expects. Every DBAPI module exposes this as ``paramstyle``:

.. code-block:: python

    import psycopg2
    import ibm_db_dbi

    print(psycopg2.paramstyle)    # pyformat, uses %s or %(name)s
    print(ibm_db_dbi.paramstyle)  # qmark, uses ?

Check ``module.paramstyle`` before writing parameterized queries. The common styles are:

======== ================================ =============================
Style    Placeholder                      Params type
======== ================================ =============================
qmark    ``WHERE id = ?``                 sequence
numeric  ``WHERE id = :1``                sequence
named    ``WHERE id = :id``               mapping
format   ``WHERE id = %s``                sequence
pyformat ``WHERE id = %(id)s``            mapping
======== ================================ =============================


``execute()`` commits by default
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

``Database.execute`` calls ``commit()`` on the connection at the end of each call, whatever the
driver's own autocommit setting is. To group several statements into one transaction, pass
``commit=False`` and commit yourself:

.. code-block:: python

    db.execute("INSERT INTO mytable VALUES (...)", params=(1, "a"), commit=False)
    db.execute("INSERT INTO mytable VALUES (...)", params=(2, "b"), commit=False)
    db.conn.commit()


Column names come back lowercase
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

``column_names()`` lowercases the names in the cursor description. ``to_dataframe()`` and
``to_dict()`` use those names, so DataFrame columns and dictionary keys are lowercase even when
the database reports them in upper case (as Db2 does for unquoted identifiers).


Example: IBM Db2
----------------

IBM's ``ibm_db_dbi`` driver is a DBAPI 2.0 module, so it works with ``Database`` without any
changes to locopy. Install the driver separately:

.. code-block:: bash

    pip install ibm_db

The values below are placeholders. Replace them with your own connection details and table names.

.. code-block:: python

    import ibm_db_dbi
    import locopy

    dsn = "DATABASE=mydb;HOSTNAME=db2.example.com;PORT=50000;PROTOCOL=TCPIP;"

    with locopy.Database(dbapi=ibm_db_dbi, dsn=dsn, user="userid", password="password") as db:
        db.execute("SELECT id, name FROM myschema.mytable WHERE id = ?", params=(1,))
        df = db.to_dataframe()
    print(df)

Db2-specific notes:

* ``ibm_db_dbi.connect`` requires a ``dsn`` argument. It can be a DSN alias or a full
  ``KEY=VALUE;`` connection string. ``port`` has no ``connect()`` keyword, so put it in the
  ``dsn``. The ``host`` and ``database`` keywords are only merged into a ``KEY=VALUE;``
  string. Connecting without a ``dsn`` raises a ``DBError``.
* To connect over SSL, add ``SECURITY=SSL;`` to the ``dsn``.
* ``ibm_db_dbi`` uses ``qmark`` placeholders (``?``), not ``%s``.
* ``ibm_db_dbi`` has autocommit off by default. ``Database.execute`` commits at the end of each
  call unless you pass ``commit=False``.
* Db2 reports unquoted column names in upper case. locopy returns them in lowercase.

Rows can also be read as dictionaries:

.. code-block:: python

    db.execute("SELECT id, name FROM myschema.mytable")
    for row in db.to_dict():
        print(row)  # {'id': 1, 'name': 'a'}
