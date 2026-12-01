import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
try:
    from app.main import Base, Shipment, Stock, Warehouse, app, get_db_session
except ImportError:
    from main import Base, Shipment, Stock, Warehouse, app, get_db_session

import pytest
pytestmark = pytest.mark.filterwarnings("ignore::PendingDeprecationWarning")

@pytest_asyncio.fixture(loop_scope="function")
async def client_and_db():
    """Создаёт изолированную БД в памяти и подменяет зависимость get_db_session для каждого теста."""
    engine = create_async_engine("sqlite+aiosqlite:///:memory:", connect_args={"check_same_thread": False})
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    session_factory = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

    async with session_factory() as seed_session:
        seed_session.add_all([
            Warehouse(id=1, name="Север", is_active=1),
            Warehouse(id=2, name="Юг", is_active=1),
            Warehouse(id=3, name="WB", is_active=1),
            Warehouse(id=4, name="Ozon", is_active=1),
            Warehouse(id=5, name="Яндекс.Маркет", is_active=1),
            Warehouse(id=7, name="WB", is_active=1),
            Warehouse(id=8, name="Ozon", is_active=1),
            Warehouse(id=9, name="Яндекс.Маркет", is_active=1),
        ])
        seed_session.add_all([
            Stock(warehouse_id=1, warehouse_name="Север", sku="SKU-101", name="Водка", physical_qty=50, available_qty=50),
            Stock(warehouse_id=2, warehouse_name="Юг", sku="SKU-101", name="Водка", physical_qty=30, available_qty=30),
        ])
        await seed_session.commit()

    async def override_get_db():
        async with session_factory() as session:
            try:
                yield session
            except Exception:
                await session.rollback()
                raise

    app.dependency_overrides[get_db_session] = override_get_db

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac, session_factory

    app.dependency_overrides.clear()
    await engine.dispose()


@pytest.mark.asyncio
async def test_income_and_single_sku_name_consistency(client_and_db):
    """Приход товара увеличивает остаток и сохраняет единое эталонное название артикула."""
    ac, session_factory = client_and_db

    # Пытаемся оформить приход существующего SKU-101 с другим названием
    resp = await ac.post(
        "/stock/income",
        data={
            "from_warehouse_id": "0",
            "warehouse_id": "1",
            "sku": "sku-101",
            "name": "Поддельное название",
            "quantity": "10",
        },
        follow_redirects=False,
    )
    assert resp.status_code == 303
    assert "kind=ok" in resp.headers["location"]

    async with session_factory() as db:
        st = (await db.execute(select(Stock).where(Stock.warehouse_id == 1, Stock.sku == "SKU-101"))).scalar_one()
        assert st.physical_qty == 60
        assert st.available_qty == 60
        assert st.name == "Водка"


@pytest.mark.asyncio
async def test_fbs_reservation_reduces_available_but_keeps_physical(client_and_db):
    """Резерв FBS уменьшает доступный остаток на ФФ, сохраняя физическое наличие на полке."""
    ac, session_factory = client_and_db

    resp = await ac.post(
        "/stock/transfer",
        data={"from_warehouse_id": "1", "to_warehouse_id": "7", "sku": "SKU-101", "quantity": "8"},
        follow_redirects=False,
    )
    assert resp.status_code == 303
    assert "kind=ok" in resp.headers["location"]

    async with session_factory() as db:
        sever = (await db.execute(select(Stock).where(Stock.warehouse_id == 1, Stock.sku == "SKU-101"))).scalar_one()
        assert sever.physical_qty == 50
        assert sever.available_qty == 42

        wb_fbs = (await db.execute(
            select(Stock).where(Stock.warehouse_id == 7, Stock.source_ff_id == 1, Stock.sku == "SKU-101")
        )).scalar_one()
        assert wb_fbs.reserved_qty == 8


@pytest.mark.asyncio
async def test_fbo_shipment_confirm_and_idempotency(client_and_db):
    """Отправка FBO проходит через статус В пути и не начисляется повторно при повторном подтверждении."""
    ac, session_factory = client_and_db

    # 1. Отправляем 15 шт. с Севера (1) на WB FBO (3)
    resp = await ac.post(
        "/stock/transfer",
        data={"from_warehouse_id": "1", "to_warehouse_id": "3", "sku": "SKU-101", "quantity": "15"},
        follow_redirects=False,
    )
    assert resp.status_code == 303

    async with session_factory() as db:
        sh = (await db.execute(select(Shipment).where(Shipment.sku == "SKU-101"))).scalar_one()
        assert sh.status == "IN_TRANSIT"
        sh_id = sh.id

    # 2. Подтверждаем доставку дважды (идемпотентность)
    ok_resp = await ac.post(f"/shipments/{sh_id}/confirm", follow_redirects=False)
    assert "kind=ok" in ok_resp.headers["location"]

    dup_resp = await ac.post(f"/shipments/{sh_id}/confirm", follow_redirects=False)
    assert "kind=err" in dup_resp.headers["location"]

    async with session_factory() as db:
        wb_fbo = (await db.execute(
            select(Stock).where(Stock.warehouse_id == 3, Stock.source_ff_id == 1, Stock.sku == "SKU-101")
        )).scalar_one()
        assert wb_fbo.transit_qty == 15


@pytest.mark.asyncio
async def test_cancel_shipment_restores_ff_stock(client_and_db):
    """Отмена отправки в пути возвращает списанный остаток обратно на склад ФФ."""
    ac, session_factory = client_and_db

    await ac.post(
        "/stock/transfer",
        data={"from_warehouse_id": "1", "to_warehouse_id": "2", "sku": "SKU-101", "quantity": "12"},
        follow_redirects=False,
    )

    async with session_factory() as db:
        sh = (await db.execute(select(Shipment).where(Shipment.status == "IN_TRANSIT"))).scalar_one()
        sh_id = sh.id

    cancel_resp = await ac.post(f"/shipments/{sh_id}/cancel", follow_redirects=False)
    assert "kind=ok" in cancel_resp.headers["location"]

    async with session_factory() as db:
        sever = (await db.execute(select(Stock).where(Stock.warehouse_id == 1, Stock.sku == "SKU-101"))).scalar_one()
        assert sever.physical_qty == 50
        assert sever.available_qty == 50
        assert sever.transit_qty == 0


@pytest.mark.asyncio
async def test_forbid_negative_stock_on_transfer(client_and_db):
    """Система блокирует попытку отгрузить больше доступного остатка на складе."""
    ac, session_factory = client_and_db

    resp = await ac.post(
        "/stock/transfer",
        data={"from_warehouse_id": "1", "to_warehouse_id": "3", "sku": "SKU-101", "quantity": "999"},
        follow_redirects=False,
    )
    assert resp.status_code == 303
    assert "kind=warn" in resp.headers["location"]

    async with session_factory() as db:
        sever = (await db.execute(select(Stock).where(Stock.warehouse_id == 1, Stock.sku == "SKU-101"))).scalar_one()
        assert sever.physical_qty == 50
        assert sever.available_qty == 50



@pytest.mark.asyncio
async def test_warehouse_archive_restore_and_csv_export(client_and_db):
    """Удаление склада в архив, восстановление со всеми остатками и выгрузка CSV-журнала."""
    ac, session_factory = client_and_db

    # Архивируем склад Юг (id=2, на нём 30 шт. SKU-101)
    del_resp = await ac.post("/warehouses/delete", data={"warehouse_id": "2"}, follow_redirects=False)
    assert "kind=ok" in del_resp.headers["location"]

    async with session_factory() as db:
        assert await db.get(Warehouse, 2) is None

    # Восстанавливаем склад Юг из архива
    res_resp = await ac.post("/warehouses/restore", data={"warehouse_name": "Юг"}, follow_redirects=False)
    assert "kind=ok" in res_resp.headers["location"]

    async with session_factory() as db:
        south_stock = (await db.execute(
            select(Stock).where(Stock.warehouse_name == "Юг", Stock.sku == "SKU-101")
        )).scalar_one()
        assert south_stock.physical_qty == 30

    # Проверяем выгрузку журнала в CSV
    csv_resp = await ac.get("/export-log")
    assert csv_resp.status_code == 200
    csv_text = csv_resp.content.decode("utf-8-sig")
    assert "Остаток после операции" in csv_text
    assert "Юг" in csv_text
