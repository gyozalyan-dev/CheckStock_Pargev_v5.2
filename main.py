import csv, json, os, uvicorn
from contextlib import asynccontextmanager
from datetime import datetime
from io import StringIO
from urllib.parse import quote
from fastapi import Depends, FastAPI, Form, Request
from fastapi.responses import HTMLResponse, RedirectResponse, StreamingResponse
from fastapi.templating import Jinja2Templates
from sqlalchemy import Column, ForeignKey, Integer, String, delete, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import declarative_base

CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
TEMPLATES_DIR = os.path.join(CURRENT_DIR, "templates") if os.path.isdir(os.path.join(CURRENT_DIR, "templates")) else CURRENT_DIR
ARCHIVE_DIR = os.path.join(CURRENT_DIR, "archive")
os.makedirs(ARCHIVE_DIR, exist_ok=True)



DB_FILE = os.path.join(CURRENT_DIR, "checkstock.db")
DATABASE_URL = os.getenv("DATABASE_URL", f"sqlite+aiosqlite:///{DB_FILE}")
connect_args = {"check_same_thread": False} if DATABASE_URL.startswith("sqlite") else {}
engine = create_async_engine(DATABASE_URL, connect_args=connect_args)
async_session = async_sessionmaker(engine, expire_on_commit=False)
Base = declarative_base()
templates = Jinja2Templates(directory=TEMPLATES_DIR)



MARKET_FBO_IDS = (3, 4, 5)
MARKET_FBS_IDS = (7, 8, 9)
ALL_MARKET_IDS = (3, 4, 5, 7, 8, 9)

class Warehouse(Base):
    __tablename__ = "warehouses"
    id = Column(Integer, primary_key=True, autoincrement=True)
    name = Column(String, nullable=False)
    is_active = Column(Integer, default=1, nullable=False)

class Stock(Base):
    __tablename__ = "stocks"
    id = Column(Integer, primary_key=True, autoincrement=True)
    warehouse_id = Column(Integer, ForeignKey("warehouses.id"), nullable=False)
    source_ff_id = Column(Integer, default=0, nullable=False)
    warehouse_name = Column(String, nullable=False)
    sku = Column(String, nullable=False)
    name = Column(String, nullable=False)
    physical_qty = Column(Integer, default=0, nullable=False)
    reserved_qty = Column(Integer, default=0, nullable=False)
    transit_qty = Column(Integer, default=0, nullable=False)
    available_qty = Column(Integer, default=0, nullable=False)

class Shipment(Base):
    __tablename__ = "shipments"
    id = Column(Integer, primary_key=True, autoincrement=True)
    shipment_type = Column(String, nullable=False)
    from_warehouse_id = Column(Integer, nullable=False)
    to_warehouse_id = Column(Integer, nullable=False)
    sku = Column(String, nullable=False)
    name = Column(String, nullable=False)
    quantity = Column(Integer, nullable=False)
    status = Column(String, default="IN_TRANSIT", nullable=False)
    created_at = Column(String, nullable=False)


class MovementLog(Base):
    __tablename__ = "movement_logs"
    id = Column(Integer, primary_key=True, index=True)
    created_at = Column(String, nullable=False)
    action_type = Column(String, nullable=False)
    sku = Column(String, nullable=False)
    name = Column(String, nullable=False)
    qty = Column(Integer, nullable=False)
    route = Column(String, nullable=False)
    balance_info = Column(String, default="")
from sqlalchemy import event

@event.listens_for(AsyncSession.sync_session_class, "before_flush")
def auto_fill_balance_info(session, flush_context, instances):
    for obj in list(session.new):
        if isinstance(obj, MovementLog) and not obj.balance_info:
            if not obj.sku or obj.sku == "-":
                obj.balance_info = "—"
                continue

            all_rows = {
                s.id: s for s in session.query(Stock).filter(Stock.sku == obj.sku).all()
                if s not in session.deleted
            }
            for n in session.new:
                if isinstance(n, Stock) and n.sku == obj.sku:
                    all_rows[id(n)] = n

            wh_names = {w.id: w.name for w in session.query(Warehouse).all()}
            parts = []

            for s in sorted(all_rows.values(), key=lambda x: (1 if x.warehouse_id in ALL_MARKET_IDS else 0, x.warehouse_id, x.source_ff_id)):
                if s.warehouse_id not in ALL_MARKET_IDS:
                    if s.warehouse_name in obj.route or "FBS" in obj.route or "FBO" in obj.route:
                        if s.physical_qty == s.available_qty:
                            parts.append(f"{s.warehouse_name}: {s.physical_qty} шт.")
                        else:
                            parts.append(f"{s.warehouse_name}: Нал.{s.physical_qty} / Дост.{s.available_qty}")
                else:
                    base_mkt = s.warehouse_name.replace(" (FBS)", "").replace(" (FBO)", "").strip()
                    if base_mkt in obj.route:
                        src_name = wh_names.get(s.source_ff_id, str(s.source_ff_id))
                        if s.reserved_qty > 0:
                            parts.append(f"{base_mkt} (от {src_name}): FBS {s.reserved_qty}")
                        if s.transit_qty > 0:
                            parts.append(f"{base_mkt} (от {src_name}): FBO {s.transit_qty}")

            obj.balance_info = " | ".join(parts) if parts else "—"
def get_archive_filepath(wh_name: str) -> str:
    safe_name = "".join(c for c in wh_name if c.isalnum() or c in (" ", "-", "_", ".")).strip() or "warehouse"
    return os.path.join(ARCHIVE_DIR, f"{safe_name}.json")

def list_archived_names() -> list[str]:
    if not os.path.isdir(ARCHIVE_DIR):
        return []
    return [f[:-5] for f in sorted(os.listdir(ARCHIVE_DIR)) if f.endswith(".json")]

def normalize_sku(sku: str) -> str:
    return sku.strip().upper()

def alert_redirect(msg: str, is_error: bool = False, kind: str = ""):
    if not kind:
        kind = "err" if is_error else "ok"
    return RedirectResponse(url=f"/?msg={quote(msg)}&kind={kind}", status_code=303)

@asynccontextmanager
async def lifespan(app: FastAPI):
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    async with async_session() as session:
        existing_wh = (await session.execute(select(Warehouse))).scalars().first()
        if not existing_wh:
            for f in os.listdir(ARCHIVE_DIR):
                if f.endswith(".json"):
                    os.remove(os.path.join(ARCHIVE_DIR, f))
            session.add_all([
                Warehouse(id=1, name="Север", is_active=1),
                Warehouse(id=2, name="Юг", is_active=1),
                Warehouse(id=3, name="WB", is_active=1),
                Warehouse(id=4, name="Ozon", is_active=1),
                Warehouse(id=5, name="Яндекс.Маркет", is_active=1),
                Warehouse(id=7, name="WB", is_active=1),
                Warehouse(id=8, name="Ozon", is_active=1),
                Warehouse(id=9, name="Яндекс.Маркет", is_active=1),
            ])
            session.add_all([
                Stock(warehouse_id=1, warehouse_name="Север", sku="SKU-101", name="Органайзер", physical_qty=10, available_qty=10),
                Stock(warehouse_id=2, warehouse_name="Юг", sku="SKU-101", name="Органайзер", physical_qty=6, available_qty=6),
                Stock(warehouse_id=1, warehouse_name="Север", sku="SKU-102", name="Контейнер", physical_qty=5, available_qty=5),
                Stock(warehouse_id=2, warehouse_name="Юг", sku="SKU-103", name="Корзина", physical_qty=4, available_qty=4),
                Stock(warehouse_id=1, warehouse_name="Север", sku="SKU-104", name="Увлажнитель воздуха", physical_qty=20, available_qty=20),
                Stock(warehouse_id=2, warehouse_name="Юг", sku="SKU-104", name="Увлажнитель воздуха", physical_qty=12, available_qty=12),
                Stock(warehouse_id=1, warehouse_name="Север", sku="SKU-105", name="Беспроводные наушники", physical_qty=35, available_qty=35),
                Stock(warehouse_id=2, warehouse_name="Юг", sku="SKU-105", name="Беспроводные наушники", physical_qty=15, available_qty=15),
                Stock(warehouse_id=1, warehouse_name="Север", sku="SKU-106", name="Термокружка", physical_qty=40, available_qty=40),
                Stock(warehouse_id=2, warehouse_name="Юг", sku="SKU-106", name="Термокружка", physical_qty=25, available_qty=25),
            ])
            await session.commit()
    yield

app = FastAPI(title="CheckStock", lifespan=lifespan)

async def get_db_session():
    async with async_session() as session:
        try:
            yield session
        except Exception:
            await session.rollback()
            raise


@app.get("/export-log")
async def export_log(db: AsyncSession = Depends(get_db_session)):
    logs = (await db.execute(select(MovementLog).order_by(MovementLog.id.asc()))).scalars().all()
    buf = StringIO()
    writer = csv.writer(buf, delimiter=",")
    writer.writerow(["ID", "Дата и время", "Операция", "Арт. (SKU)", "Товар", "Кол-во", "Маршрут", "Остаток после операции"])

    for log in logs:
        writer.writerow([
            log.id,
            log.created_at,
            log.action_type,
            log.sku,
            log.name,
            log.qty,
            log.route,
            log.balance_info or "—"
        ])

    content = buf.getvalue().encode("utf-8-sig")
    return StreamingResponse(
        iter([content]),
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": "attachment; filename=movement_log.csv"}
    )

@app.get("/", response_class=HTMLResponse)
async def index_endpoint(request: Request, db: AsyncSession = Depends(get_db_session)):
    active_ff = (await db.execute(
        select(Warehouse).where(Warehouse.is_active == True, Warehouse.id.not_in(ALL_MARKET_IDS)).order_by(Warehouse.id)
    )).scalars().all()

    all_wh_list = (await db.execute(select(Warehouse).order_by(Warehouse.id))).scalars().all()
    wh_map = {w.id: w for w in all_wh_list}

    raw_stocks = (await db.execute(select(Stock).order_by(Stock.warehouse_id, Stock.sku, Stock.source_ff_id))).scalars().all()
    display_stocks = []
    existing_ff_ids = set()

    for s in raw_stocks:
        if s.warehouse_id == 99:
            continue
        if s.warehouse_id in ALL_MARKET_IDS:
            if s.reserved_qty > 0 or s.transit_qty > 0:
                base_mkt = s.warehouse_name.replace(" (FBO)", "").replace(" (FBS)", "").strip()
                s.warehouse_name = base_mkt
                display_stocks.append(s)
        else:
            wh_obj = wh_map.get(s.warehouse_id)
            if wh_obj and wh_obj.is_active:
                s.warehouse_name = wh_obj.name
                display_stocks.append(s)
                existing_ff_ids.add(s.warehouse_id)

    for wh in active_ff:
        if wh.id not in existing_ff_ids:
            display_stocks.append(Stock(
                warehouse_id=wh.id, source_ff_id=0, warehouse_name=wh.name,
                sku="—", name="Склад пустой", physical_qty=0, reserved_qty=0, transit_qty=0, available_qty=0
            ))

    shipments = (await db.execute(select(Shipment).order_by(Shipment.id.desc()))).scalars().all()
    logs = (await db.execute(select(MovementLog).order_by(MovementLog.id.desc()).limit(100))).scalars().all()

    return templates.TemplateResponse(request, "index.html", {
        "stocks": display_stocks,
        "active_ff_warehouses": active_ff,
        "archived_names": list_archived_names(),
        "wh_map": wh_map,
        "shipments": shipments,
        "logs": logs,
        "market_ids": ALL_MARKET_IDS,
        "fbo_ids": MARKET_FBO_IDS,
        "fbs_ids": MARKET_FBS_IDS
    })

@app.post("/warehouses/add")
async def add_warehouse(name: str = Form(...), db: AsyncSession = Depends(get_db_session)):
    clean_name = name.strip()
    if not clean_name:
        return alert_redirect("Введите название нового склада ФФ!", is_error=True)
    if (await db.execute(select(Warehouse).where(func.lower(Warehouse.name) == clean_name.lower()))).scalar_one_or_none():
        return alert_redirect(f"Склад с названием «{clean_name}» уже существует!", is_error=True)
    max_id = max((w.id for w in (await db.execute(select(Warehouse))).scalars().all()), default=9)
    db.add(Warehouse(id=max_id + 1, name=clean_name, is_active=1))
    db.add(MovementLog(
        created_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        action_type="Создание ФФ",
        sku="-",
        name=clean_name,
        qty=0,
        route=f"Создан новый склад ФФ: {clean_name}"
    ))
    await db.commit()
    return alert_redirect(f"Склад ФФ «{clean_name}» успешно создан!")

@app.post("/warehouses/rename")
async def rename_warehouse(warehouse_id: int = Form(...), new_name: str = Form(...), db: AsyncSession = Depends(get_db_session)):
    clean_name = new_name.strip()
    if not clean_name or warehouse_id in ALL_MARKET_IDS:
        return alert_redirect("Некорректное название или системный маркетплейс!", is_error=True)
    wh = await db.get(Warehouse, warehouse_id)
    if not wh:
        return alert_redirect("Склад не найден!", is_error=True)
    if (await db.execute(select(Warehouse).where(func.lower(Warehouse.name) == clean_name.lower(), Warehouse.id != warehouse_id))).scalar_one_or_none():
        return alert_redirect(f"Склад с названием «{clean_name}» уже существует!", is_error=True)

    old_name, wh.name = wh.name, clean_name
    wh_stocks = (await db.execute(select(Stock).where(Stock.warehouse_id == warehouse_id))).scalars().all()
    for s in wh_stocks:
        s.warehouse_name = clean_name

    db.add(MovementLog(
        created_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        action_type="Переименование ФФ",
        sku="-",
        name=clean_name,
        qty=0,
        route=f"Склад ФФ «{old_name}» переименован в «{clean_name}»"
    ))
    await db.commit()
    return alert_redirect(f"Склад «{old_name}» переименован в «{clean_name}»!")

@app.post("/warehouses/delete")
async def delete_warehouse(warehouse_id: int = Form(...), db: AsyncSession = Depends(get_db_session)):
    if warehouse_id in ALL_MARKET_IDS:
        return alert_redirect("Нельзя удалить системный маркетплейс!", is_error=True)
    wh = await db.get(Warehouse, warehouse_id)
    if not wh:
        return alert_redirect("Склад не найден!", is_error=True)

    active_shipments = (await db.execute(
        select(Shipment).where(
            Shipment.status == "IN_TRANSIT",
            or_(Shipment.from_warehouse_id == warehouse_id, Shipment.to_warehouse_id == warehouse_id)
        )
    )).scalars().first()
    if active_shipments:
        return alert_redirect(f"Нельзя удалить склад «{wh.name}»: по нему есть незакрытые отправки в пути!", is_error=True)

    linked_mkt = (await db.execute(
          select(Stock).where(
            Stock.warehouse_id.in_(MARKET_FBS_IDS),
            Stock.source_ff_id == warehouse_id,
            Stock.reserved_qty > 0
         )
    )).scalars().first()
    if linked_mkt:
        return alert_redirect(f"Нельзя удалить склад «{wh.name}»: по нему числятся резервы FBS!", is_error=True)

    wh_name = wh.name
    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    wh_stocks = (await db.execute(select(Stock).where(Stock.warehouse_id == warehouse_id))).scalars().all()
    stocks_dump = [
        {"sku": s.sku, "name": s.name, "physical_qty": s.physical_qty,
         "reserved_qty": s.reserved_qty, "transit_qty": s.transit_qty, "available_qty": s.available_qty}
        for s in wh_stocks
    ]
    all_logs = (await db.execute(select(MovementLog).order_by(MovementLog.id.asc()))).scalars().all()
    wh_logs = [
        {"created_at": lg.created_at, "action_type": lg.action_type, "sku": lg.sku,
         "name": lg.name, "qty": lg.qty, "route": lg.route}
        for lg in all_logs if wh_name in lg.route or wh_name == lg.name
    ]

    filepath = get_archive_filepath(wh_name)
    with open(filepath, "w", encoding="utf-8") as f:
        json.dump({"warehouse_id": warehouse_id, "warehouse_name": wh_name,
                   "archived_at": now_str, "stocks": stocks_dump, "logs": wh_logs}, f, ensure_ascii=False, indent=2)

    await db.execute(delete(Stock).where(Stock.warehouse_id == warehouse_id))
    await db.delete(wh)
    db.add(MovementLog(
        created_at=now_str, action_type="Удаление ФФ (в архив)", sku="-", name=wh_name,
        qty=sum(i["physical_qty"] for i in stocks_dump),
        route=f"Склад ФФ «{wh_name}» перенесён в архив ({os.path.basename(filepath)})"
    ))
    await db.commit()
    return alert_redirect(f"Склад «{wh_name}» ушёл в архив ({os.path.basename(filepath)})!")


@app.post("/warehouses/restore")
async def restore_warehouse(warehouse_name: str = Form(...), db: AsyncSession = Depends(get_db_session)):
    filepath = get_archive_filepath(warehouse_name)
    if not os.path.exists(filepath):
        return alert_redirect(f"Файл архива для склада «{warehouse_name}» не найден!", is_error=True)

    with open(filepath, "r", encoding="utf-8") as f:
        payload = json.load(f)

    restored_name = payload["warehouse_name"]
    orig_id = payload.get("warehouse_id")
    if orig_id and await db.get(Warehouse, orig_id):
        new_id = max((w.id for w in (await db.execute(select(Warehouse))).scalars().all()), default=9) + 1
    else:
        new_id = orig_id

    restored_wh = Warehouse(id=new_id, name=restored_name, is_active=1)
    db.add(restored_wh)
    await db.flush()

    items = payload.get("stocks", [])
    for item in items:
        db.add(Stock(warehouse_id=restored_wh.id, warehouse_name=restored_name, **item))

    db.add(MovementLog(
        created_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"), action_type="Восстановление ФФ",
        sku="-", name=restored_name, qty=sum(i["physical_qty"] for i in items),
        route=f"Склад ФФ «{restored_name}» восстановлен из архива"
    ))
    await db.commit()
    os.remove(filepath)
    return alert_redirect(f"Склад «{restored_name}» восстановлен из архива со всеми товарами!")


@app.post("/stock/income")
async def stock_income(
    from_warehouse_id: int = Form(0),
    warehouse_id: int = Form(...),
    sku: str = Form(...),
    name: str = Form(""),
    quantity: int = Form(...),
    db: AsyncSession = Depends(get_db_session)
):
    clean_sku = sku.strip().upper()
    clean_name = name.strip()
    if not clean_sku or quantity <= 0 or warehouse_id in ALL_MARKET_IDS:
        return alert_redirect("Недопустимая операция!", is_error=True)

    wh = await db.get(Warehouse, warehouse_id)
    if not wh or not wh.is_active:
        return alert_redirect("Склад не найден!", is_error=True)

    existing_any = (await db.execute(select(Stock).where(Stock.sku == clean_sku))).scalars().first()
    if existing_any:
        clean_name = existing_any.name
    elif not clean_name:
        return alert_redirect("Укажите наименование для нового товара!", is_error=True)

    if from_warehouse_id in MARKET_FBO_IDS:
        mkt_wh = await db.get(Warehouse, from_warehouse_id)
        mkt_stock = (await db.execute(select(Stock).where(
            Stock.warehouse_id == from_warehouse_id,
            Stock.source_ff_id == warehouse_id,
            Stock.sku == clean_sku
        ))).scalar_one_or_none()
        if not mkt_stock:
            other_fbo = (await db.execute(select(Stock).where(
                Stock.warehouse_id == from_warehouse_id,
                Stock.sku == clean_sku,
                Stock.transit_qty > 0
            ))).scalars().first()
            if other_fbo:
                owner_wh = await db.get(Warehouse, other_fbo.source_ff_id)
                owner_name = owner_wh.name if owner_wh else str(other_fbo.source_ff_id)
                return alert_redirect(
                    f"Недопустимая операция! Товар на {mkt_wh.name} (FBO) относится к складу «{owner_name}» — вернуть его можно только туда.",
                    is_error=True
                )
            return alert_redirect(f"Недостаточно товара на складе {mkt_wh.name} (FBO) от склада {wh.name}!", is_error=True)
        if mkt_stock.transit_qty < quantity:
            return alert_redirect(f"Недостаточно товара на складе {mkt_wh.name} (FBO) от склада {wh.name}!", is_error=True)

        mkt_stock.transit_qty -= quantity
        if mkt_stock.physical_qty == 0 and mkt_stock.reserved_qty == 0 and mkt_stock.transit_qty == 0:
            await db.delete(mkt_stock)

        db.add(Shipment(
            from_warehouse_id=from_warehouse_id,
            to_warehouse_id=warehouse_id,
            shipment_type="Возврат FBO",
            sku=clean_sku,
            name=clean_name,
            quantity=quantity,
            status="IN_TRANSIT",
            created_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        ))
        db.add(MovementLog(
            created_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            action_type=f"Возврат с {mkt_wh.name} (FBO)",
            sku=clean_sku,
            name=clean_name,
            qty=quantity,
            route=f"{mkt_wh.name} (FBO, от {wh.name}) -> {wh.name} (в пути)"
        ))
        await db.commit()
        return alert_redirect(f"Оформлен возврат {quantity} шт. {clean_sku} с {mkt_wh.name} (FBO) в путь на {wh.name}!")

    elif from_warehouse_id in MARKET_FBS_IDS:
        fbs_wh = await db.get(Warehouse, from_warehouse_id)
        fbs_stock = (await db.execute(select(Stock).where(
            Stock.warehouse_id == from_warehouse_id,
            Stock.source_ff_id == warehouse_id,
            Stock.sku == clean_sku
        ))).scalar_one_or_none()
        ff_stock = (await db.execute(select(Stock).where(
            Stock.warehouse_id == warehouse_id,
            Stock.sku == clean_sku
        ))).scalar_one_or_none()

        if not fbs_stock:
            other_fbs = (await db.execute(select(Stock).where(
                Stock.warehouse_id == from_warehouse_id,
                Stock.sku == clean_sku,
                Stock.reserved_qty > 0
            ))).scalars().first()
            if other_fbs:
                owner_wh = await db.get(Warehouse, other_fbs.source_ff_id)
                owner_name = owner_wh.name if owner_wh else str(other_fbs.source_ff_id)
                return alert_redirect(
                    f"Недопустимая операция! Товар из резерва {fbs_wh.name} относится к складу «{owner_name}» — вернуть его можно только туда.",
                    is_error=True
                )
            return alert_redirect(f"Недостаточно товара в резерве {fbs_wh.name} от склада {wh.name}!", is_error=True)

        if fbs_stock.reserved_qty < quantity:
            return alert_redirect(f"Недостаточно товара в резерве {fbs_wh.name} от склада {wh.name}!", is_error=True)

        fbs_stock.reserved_qty -= quantity
        if fbs_stock.physical_qty == 0 and fbs_stock.reserved_qty == 0 and fbs_stock.transit_qty == 0:
            await db.delete(fbs_stock)

        if ff_stock:
            ff_stock.reserved_qty = max(0, ff_stock.reserved_qty - quantity)
            ff_stock.available_qty = min(ff_stock.physical_qty, ff_stock.available_qty + quantity)

        db.add(MovementLog(
            created_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            action_type=f"Возврат с {fbs_wh.name} (FBS)",
            sku=clean_sku,
            name=clean_name,
            qty=quantity,
            route=f"{fbs_wh.name} (FBS, от {wh.name}) -> {wh.name} (+{quantity} в доступ.)"
        ))
        await db.commit()
        return alert_redirect(f"Возвращено {quantity} шт. {clean_sku} из резерва {fbs_wh.name} (FBS) на склад {wh.name}!")

    elif from_warehouse_id == 0:
        action_label = "Приход от поставщика"
        route_label = f"Поставщик -> {wh.name}"
    else:
        return alert_redirect("Недопустимая операция!", is_error=True)

    stock = (await db.execute(select(Stock).where(Stock.warehouse_id == warehouse_id, Stock.sku == clean_sku))).scalar_one_or_none()
    if stock:
        stock.physical_qty += quantity
        stock.available_qty += quantity
    else:
        db.add(Stock(warehouse_id=warehouse_id, source_ff_id=0, warehouse_name=wh.name, sku=clean_sku, name=clean_name, physical_qty=quantity, available_qty=quantity))

    db.add(MovementLog(
        created_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        action_type=action_label,
        sku=clean_sku,
        name=clean_name,
        qty=quantity,
        route=route_label
    ))
    await db.commit()
    return alert_redirect(f"{action_label}: {clean_sku} ({quantity} шт.) -> {wh.name}")

@app.post("/stock/transfer")
async def stock_transfer(
    from_warehouse_id: int = Form(...),
    to_warehouse_id: int = Form(...),
    sku: str = Form(...),
    quantity: int = Form(...),
    db: AsyncSession = Depends(get_db_session)
):
    clean_sku = sku.strip().upper()
    if not clean_sku or quantity <= 0:
        return alert_redirect("Недопустимая операция!", kind="err")

    any_stock = (await db.execute(select(Stock).where(Stock.sku == clean_sku))).scalars().first()
    if not any_stock:
        return alert_redirect(f"Артикул {clean_sku} не найден!", kind="err")
    clean_name = any_stock.name

    # 1. ОТПРАВКА ИЗ РЕЗЕРВА FBS (в FBO или Клиенту)
    if from_warehouse_id in MARKET_FBS_IDS:
        fbs_wh = await db.get(Warehouse, from_warehouse_id)
        fbs_name = fbs_wh.name.replace(" (FBS)", "").strip()

        if to_warehouse_id in MARKET_FBO_IDS:
            dest_wh = await db.get(Warehouse, to_warehouse_id)
            if not dest_wh or fbs_name.lower() not in dest_wh.name.lower():
                return alert_redirect(
                    f"Запрещённая операция: резерв {fbs_wh.name} нельзя отправить на {dest_wh.name if dest_wh else 'чужой маркетплейс'}!",
                    kind="err"
                )
        elif to_warehouse_id != 99:
            return alert_redirect(
                f"Запрещённая операция: резерв {fbs_wh.name} можно отправить только на {fbs_name} (FBO) или Клиенту!",
                kind="err"
            )

        fbs_stocks = (await db.execute(
            select(Stock).where(
                Stock.warehouse_id == from_warehouse_id,
                Stock.sku == clean_sku,
                Stock.reserved_qty > 0
            ).order_by(Stock.id.asc())
        )).scalars().all()

        total_fbs = sum(s.reserved_qty for s in fbs_stocks)
        if total_fbs < quantity:
            return alert_redirect(
                f"Недостаточно товара {clean_sku} в резерве {fbs_wh.name} (в резерве: {total_fbs} шт.)!",
                kind="warn"
            )

        if to_warehouse_id in MARKET_FBO_IDS:
            dest_wh = await db.get(Warehouse, to_warehouse_id)
            rem = quantity
            for f_st in fbs_stocks:
                if rem <= 0:
                    break
                take = min(f_st.reserved_qty, rem)
                rem -= take
                f_st.reserved_qty -= take
                ff_id = f_st.source_ff_id

                if f_st.physical_qty == 0 and f_st.reserved_qty == 0 and f_st.transit_qty == 0:
                    await db.delete(f_st)

                ff_st = (await db.execute(
                    select(Stock).where(Stock.warehouse_id == ff_id, Stock.sku == clean_sku)
                )).scalar_one_or_none()
                if ff_st:
                    ff_st.physical_qty = max(0, ff_st.physical_qty - take)
                    ff_st.transit_qty += take
                    ff_st.reserved_qty = max(0, ff_st.reserved_qty - take)

                db.add(Shipment(
                    from_warehouse_id=ff_id,
                    to_warehouse_id=to_warehouse_id,
                    shipment_type=f"{fbs_name} (FBS)",
                    sku=clean_sku,
                    name=clean_name,
                    quantity=take,
                    status="IN_TRANSIT",
                    created_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                ))

            db.add(MovementLog(
                created_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                action_type=f"Отправка ({fbs_name} FBS -> FBO)",
                sku=clean_sku,
                name=clean_name,
                qty=quantity,
                route=f"{fbs_name} (FBS) -> {dest_wh.name} (FBO)"
            ))
            await db.commit()
            return alert_redirect(f"Отправлено {quantity} шт. {clean_sku} из резерва {fbs_name} (FBS) в путь на {dest_wh.name} (FBO)!", kind="ok")

        if to_warehouse_id == 99:
            existing_client_ships = (await db.execute(
                select(Shipment).where(Shipment.to_warehouse_id == 99)
            )).scalars().all()
            client_num = len(existing_client_ships) + 1
            client_label = f"Клиент #{client_num}"

            rem = quantity
            for f_st in fbs_stocks:
                if rem <= 0:
                    break
                take = min(f_st.reserved_qty, rem)
                rem -= take
                f_st.reserved_qty -= take
                ff_id = f_st.source_ff_id

                if f_st.physical_qty == 0 and f_st.reserved_qty == 0 and f_st.transit_qty == 0:
                    await db.delete(f_st)

                ff_st = (await db.execute(
                    select(Stock).where(Stock.warehouse_id == ff_id, Stock.sku == clean_sku)
                )).scalar_one_or_none()
                if ff_st:
                    ff_st.physical_qty = max(0, ff_st.physical_qty - take)
                    ff_st.reserved_qty = max(0, ff_st.reserved_qty - take)

                db.add(Shipment(
                    from_warehouse_id=ff_id,
                    to_warehouse_id=99,
                    shipment_type=f"{fbs_name} (FBS) -> {client_label}",
                    sku=clean_sku,
                    name=clean_name,
                    quantity=take,
                    status="IN_TRANSIT",
                    created_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                ))

            db.add(MovementLog(
                created_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                action_type=f"Отправка ({fbs_name} FBS -> {client_label})",
                sku=clean_sku,
                name=clean_name,
                qty=quantity,
                route=f"{fbs_name} (FBS) -> {client_label}"
            ))
            await db.commit()
            return alert_redirect(f"Отправлено в путь {quantity} шт. {clean_sku}: {fbs_name} (FBS) -> {client_label}!", kind="ok")

        return alert_redirect("Недопустимая операция!", kind="err")
    # 2. ОТПРАВКА СО СКЛАДА ФФ
    if from_warehouse_id in MARKET_FBO_IDS or from_warehouse_id == to_warehouse_id:
        return alert_redirect("Запрещённая операция: нельзя отправить товар на тот же самый склад!", kind="err")

    if to_warehouse_id == 99:
        return alert_redirect("Запрещённая операция: отправка Клиенту возможна только из резерва FBS!", kind="err")

    src_wh = await db.get(Warehouse, from_warehouse_id)
    if not src_wh or not src_wh.is_active:
        return alert_redirect("Склад-отправитель не найден!", kind="err")

    src_stock = (await db.execute(
        select(Stock).where(Stock.warehouse_id == from_warehouse_id, Stock.sku == clean_sku)
    )).scalar_one_or_none()

    if not src_stock or src_stock.available_qty < quantity:
        avail_here = src_stock.available_qty if src_stock else 0

        if to_warehouse_id not in ALL_MARKET_IDS and to_warehouse_id != 99:
            return alert_redirect(
                f"На складе ФФ «{src_wh.name}» доступно товара {clean_sku} только {avail_here} шт. (запрошено {quantity} шт.)!",
                kind="warn"
            )

        active_ff_ids = (await db.execute(
            select(Warehouse.id).where(
                Warehouse.is_active == True,
                Warehouse.id.not_in(ALL_MARKET_IDS),
                Warehouse.id != 99
            )
        )).scalars().all()

        other_ff = (await db.execute(
            select(Stock).where(
                Stock.sku == clean_sku,
                Stock.warehouse_id != from_warehouse_id,
                Stock.warehouse_id.in_(active_ff_ids),
                Stock.available_qty > 0
            )
        )).scalars().all()

        fbo_items = (await db.execute(
            select(Stock).where(
                Stock.sku == clean_sku,
                Stock.warehouse_id.in_(MARKET_FBO_IDS),
                Stock.transit_qty > 0
            )
        )).scalars().all()

        parts = [f"в «{src_wh.name}» доступно {avail_here} шт."]
        total_network = avail_here

        for item in other_ff:
            parts.append(f"в «{item.warehouse_name}» — {item.available_qty} шт.")
            total_network += item.available_qty
        for item in fbo_items:
            mkt_label = item.warehouse_name if "(FBO)" in item.warehouse_name else f"{item.warehouse_name} (FBO)"
            parts.append(f"в {mkt_label} — {item.transit_qty} шт.")
            total_network += item.transit_qty

        shortage = quantity - total_network
        shortage_text = f" Общая нехватка: [[RED:{shortage} шт.]]" if shortage > 0 else ""

        return alert_redirect(
            f"Получена заявка на {quantity} шт. {clean_sku}: {', '.join(parts)}. Итого в сети: {total_network} шт.{shortage_text}",
            kind="warn"
        )

    dest_wh = await db.get(Warehouse, to_warehouse_id)
    if not dest_wh:
        return alert_redirect("Склад-получатель не найден!", kind="err")

    # 2б. Постановка в резерв FBS на полке ФФ
    if to_warehouse_id in MARKET_FBS_IDS:
        fbs_name = dest_wh.name.replace(" (FBS)", "").strip()
        src_stock.available_qty -= quantity

        fbs_stock = (await db.execute(
            select(Stock).where(
                Stock.warehouse_id == to_warehouse_id,
                Stock.source_ff_id == from_warehouse_id,
                Stock.sku == clean_sku
            )
        )).scalar_one_or_none()

        if fbs_stock:
            fbs_stock.reserved_qty += quantity
        else:
            db.add(Stock(
                warehouse_id=to_warehouse_id,
                source_ff_id=from_warehouse_id,
                warehouse_name=dest_wh.name,
                sku=clean_sku,
                name=clean_name,
                physical_qty=0,
                reserved_qty=quantity,
                transit_qty=0,
                available_qty=0
            ))

        db.add(MovementLog(
            created_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            action_type="Резерв (FBS)",
            sku=clean_sku,
            name=clean_name,
            qty=quantity,
            route=f"{src_wh.name} -> {fbs_name} (в резерв на полке)"
        ))
        await db.commit()
        return alert_redirect(f"Зарезервировано {quantity} шт. {clean_sku} для {fbs_name} (FBS) на складе {src_wh.name}!", kind="ok")

    # 2в. Отправка в путь (Перемещение ФФ -> ФФ или Поставка ФФ -> FBO)
    if to_warehouse_id not in MARKET_FBO_IDS and not dest_wh.is_active:
        return alert_redirect("Склад-получатель в архиве!", kind="err")

    src_stock.physical_qty -= quantity
    src_stock.available_qty -= quantity
    src_stock.transit_qty += quantity

    sh_type = "FBO" if to_warehouse_id in MARKET_FBO_IDS else "FF"
    db.add(Shipment(
        from_warehouse_id=from_warehouse_id,
        to_warehouse_id=to_warehouse_id,
        shipment_type=sh_type,
        sku=clean_sku,
        name=clean_name,
        quantity=quantity,
        status="IN_TRANSIT",
        created_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    ))
    db.add(MovementLog(
        created_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        action_type=f"Отправка ({sh_type})",
        sku=clean_sku,
        name=clean_name,
        qty=quantity,
        route=f"{src_wh.name} -> {dest_wh.name}"
    ))
    await db.commit()
    return alert_redirect(f"Отправлено {quantity} шт. {clean_sku}: {src_wh.name} -> {dest_wh.name}", kind="ok")

@app.post("/shipments/{shipment_id}/confirm")
async def confirm_shipment(shipment_id: int, db: AsyncSession = Depends(get_db_session)):
    sh = await db.get(Shipment, shipment_id)
    if not sh or sh.status != "IN_TRANSIT":
        return alert_redirect("Эта отправка уже закрыта!", is_error=True)

    # Доставка клиенту по FBS
    if sh.to_warehouse_id == 99:
        sh.status = "DELIVERED"
        db.add(MovementLog(
            created_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            action_type="Доставлено клиенту (FBS)",
            sku=sh.sku,
            name=sh.name,
            qty=sh.quantity,
            route=f"{sh.shipment_type} (получено)"
        ))
        await db.commit()
        return alert_redirect(f"Доставка подтверждена: {sh.quantity} шт. {sh.sku} ({sh.shipment_type})!")

    src_wh = await db.get(Warehouse, sh.from_warehouse_id)
    dest_wh = await db.get(Warehouse, sh.to_warehouse_id)

    if sh.shipment_type.startswith("Возврат с "):
        mkt_id = sh.from_warehouse_id
        mkt_st = (await db.execute(
            select(Stock).where(
                Stock.warehouse_id == mkt_id,
                Stock.source_ff_id == sh.to_warehouse_id,
                Stock.sku == sh.sku
            )
        )).scalar_one_or_none()

        if mkt_st:
            mkt_st.transit_qty = max(0, mkt_st.transit_qty - sh.quantity)
            if mkt_st.physical_qty == 0 and mkt_st.reserved_qty == 0 and mkt_st.transit_qty == 0:
                await db.delete(mkt_st)

        dest_st = (await db.execute(
            select(Stock).where(Stock.warehouse_id == sh.to_warehouse_id, Stock.sku == sh.sku)
        )).scalar_one_or_none()
        if dest_st:
            dest_st.physical_qty += sh.quantity
            dest_st.available_qty += sh.quantity
        else:
            db.add(Stock(
                warehouse_id=sh.to_warehouse_id,
                source_ff_id=0,
                warehouse_name=dest_wh.name,
                sku=sh.sku,
                name=sh.name,
                physical_qty=sh.quantity,
                reserved_qty=0,
                transit_qty=0,
                available_qty=sh.quantity
            ))

        sh.status = "DELIVERED"
        db.add(MovementLog(
            created_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            action_type=f"Доставлено ({sh.shipment_type})",
            sku=sh.sku,
            name=sh.name,
            qty=sh.quantity,
            route=f"{src_wh.name} -> {dest_wh.name}"
        ))
        await db.commit()
        return alert_redirect(f"Возврат принят на склад {dest_wh.name}: {sh.quantity} шт. {sh.sku}!")

    src_st = (await db.execute(
        select(Stock).where(Stock.warehouse_id == sh.from_warehouse_id, Stock.sku == sh.sku)
    )).scalar_one_or_none()
    if src_st:
        src_st.transit_qty = max(0, src_st.transit_qty - sh.quantity)

    if sh.to_warehouse_id in MARKET_FBO_IDS:
        fbo_st = (await db.execute(
            select(Stock).where(
                Stock.warehouse_id == sh.to_warehouse_id,
                Stock.source_ff_id == sh.from_warehouse_id,
                Stock.sku == sh.sku
            )
        )).scalar_one_or_none()
        if fbo_st:
            fbo_st.transit_qty += sh.quantity
        else:
            db.add(Stock(
                warehouse_id=sh.to_warehouse_id,
                source_ff_id=sh.from_warehouse_id,
                warehouse_name=dest_wh.name,
                sku=sh.sku,
                name=sh.name,
                physical_qty=0,
                reserved_qty=0,
                transit_qty=sh.quantity,
                available_qty=0
            ))
    else:
        dest_st = (await db.execute(
            select(Stock).where(Stock.warehouse_id == sh.to_warehouse_id, Stock.sku == sh.sku)
        )).scalar_one_or_none()
        if dest_st:
            dest_st.physical_qty += sh.quantity
            dest_st.available_qty += sh.quantity
        else:
            db.add(Stock(
                warehouse_id=sh.to_warehouse_id,
                source_ff_id=0,
                warehouse_name=dest_wh.name,
                sku=sh.sku,
                name=sh.name,
                physical_qty=sh.quantity,
                reserved_qty=0,
                transit_qty=0,
                available_qty=sh.quantity
            ))

    sh.status = "DELIVERED"
    db.add(MovementLog(
        created_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        action_type=f"Доставлено ({sh.shipment_type})",
        sku=sh.sku,
        name=sh.name,
        qty=sh.quantity,
        route=f"{src_wh.name} -> {dest_wh.name}"
    ))
    await db.commit()
    return alert_redirect(f"Доставка подтверждена: {sh.quantity} шт. {sh.sku} на {dest_wh.name}!")

@app.post("/shipments/{shipment_id}/cancel")
async def cancel_shipment(shipment_id: int, db: AsyncSession = Depends(get_db_session)):
    sh = await db.get(Shipment, shipment_id)
    if not sh or sh.status != "IN_TRANSIT":
        return alert_redirect("Отправка уже закрыта!", is_error=True)

    # Отмена доставки клиенту -> возврат товара в резерв FBS и на полку ФФ
    if sh.to_warehouse_id == 99:
        ff_wh = await db.get(Warehouse, sh.from_warehouse_id)
        ff_st = (await db.execute(
            select(Stock).where(Stock.warehouse_id == sh.from_warehouse_id, Stock.sku == sh.sku)
        )).scalar_one_or_none()
        if ff_st:
            ff_st.physical_qty += sh.quantity
        else:
            db.add(Stock(
                warehouse_id=sh.from_warehouse_id,
                source_ff_id=0,
                warehouse_name=ff_wh.name if ff_wh else "ФФ",
                sku=sh.sku,
                name=sh.name,
                physical_qty=sh.quantity,
                reserved_qty=0,
                transit_qty=0,
                available_qty=0
            ))

        fbs_id = 7
        fbs_name = "WB (FBS)"
        if sh.shipment_type.startswith("Ozon"):
            fbs_id, fbs_name = 8, "Ozon (FBS)"
        elif sh.shipment_type.startswith("Яндекс"):
            fbs_id, fbs_name = 9, "Яндекс.Маркет (FBS)"

        fbs_st = (await db.execute(
            select(Stock).where(
                Stock.warehouse_id == fbs_id,
                Stock.source_ff_id == sh.from_warehouse_id,
                Stock.sku == sh.sku
            )
        )).scalar_one_or_none()
        if fbs_st:
            fbs_st.reserved_qty += sh.quantity
        else:
            db.add(Stock(
                warehouse_id=fbs_id,
                source_ff_id=sh.from_warehouse_id,
                warehouse_name=fbs_name,
                sku=sh.sku,
                name=sh.name,
                physical_qty=0,
                reserved_qty=sh.quantity,
                transit_qty=0,
                available_qty=0
            ))

        sh.status = "CANCELLED"
        db.add(MovementLog(
            created_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            action_type="Отмена доставки клиенту",
            sku=sh.sku,
            name=sh.name,
            qty=sh.quantity,
            route=f"Отмена: {sh.shipment_type} (возврат в резерв FBS)"
        ))
        await db.commit()
        return alert_redirect(f"Доставка клиенту отменена: {sh.quantity} шт. {sh.sku} возвращены в резерв {fbs_name}!")

    src_wh = await db.get(Warehouse, sh.from_warehouse_id)
    dest_wh = await db.get(Warehouse, sh.to_warehouse_id)

    if sh.shipment_type.startswith("Возврат с "):
        mkt_st = (await db.execute(
            select(Stock).where(
                Stock.warehouse_id == sh.from_warehouse_id,
                Stock.source_ff_id == sh.to_warehouse_id,
                Stock.sku == sh.sku
            )
        )).scalar_one_or_none()
        if mkt_st:
            mkt_st.transit_qty += sh.quantity
        sh.status = "CANCELLED"
        db.add(MovementLog(
            created_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            action_type=f"Отмена ({sh.shipment_type})",
            sku=sh.sku,
            name=sh.name,
            qty=sh.quantity,
            route=f"Отмена: {src_wh.name} -> {dest_wh.name}"
        ))
        await db.commit()
        return alert_redirect(f"Возврат отменён: {sh.quantity} шт. {sh.sku} снова на {src_wh.name}!")

    src_st = (await db.execute(
        select(Stock).where(Stock.warehouse_id == sh.from_warehouse_id, Stock.sku == sh.sku)
    )).scalar_one_or_none()
    if src_st:
        src_st.physical_qty += sh.quantity
        src_st.available_qty += sh.quantity
        src_st.transit_qty = max(0, src_st.transit_qty - sh.quantity)

    sh.status = "CANCELLED"
    db.add(MovementLog(
        created_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        action_type=f"Отмена ({sh.shipment_type})",
        sku=sh.sku,
        name=sh.name,
        qty=sh.quantity,
        route=f"Отмена: {src_wh.name} -> {dest_wh.name}"
    ))
    await db.commit()
    return alert_redirect(f"Отправка отменена: {sh.quantity} шт. {sh.sku} возвращены на {src_wh.name}!")

if __name__ == "__main__":
    uvicorn.run(app, host="127.0.0.1", port=5050)
