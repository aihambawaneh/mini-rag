from typing import Dict, Any, List, Optional
from bson.objectid import ObjectId
from pymongo import InsertOne, ASCENDING, DESCENDING

from .BaseDataModel import BaseDataModel
from .db_schemes import DataChunk
from .enums.DataBaseEnum import DataBaseEnum


class ChunkModel(BaseDataModel):
    def __init__(self, db_client: object):
        """
        db_client: عادة AsyncIOMotorDatabase
        """
        super().__init__(db_client=db_client)
        self.collection = self.db_client[DataBaseEnum.COLLECTION_CHUNK_NAME.value]

    @classmethod
    async def create_instance(cls, db_client: object):
        instance = cls(db_client)
        await instance.init_collection()
        return instance

    async def init_collection(self):
        """
        تهيئة المجموعة وإنشاء الفهارس بدون الاعتماد على DataChunk.get_indexes()
        """
        coll_name = DataBaseEnum.COLLECTION_CHUNK_NAME.value

        # تأكيد مرجع المجموعة
        all_collections = await self.db_client.list_collection_names()
        self.collection = self.db_client[coll_name]  # سواء كانت موجودة أم لا، المرجع ثابت

        # جلب الفهارس الحالية
        existing_indexes = await self.collection.index_information()  # dict: name -> spec

        # قراءة حقول Pydantic (v2 أو v1)
        fields: Dict[str, Any] = {}
        if hasattr(DataChunk, "model_fields"):          # Pydantic v2
            fields = getattr(DataChunk, "model_fields")
        elif hasattr(DataChunk, "__fields__"):          # Pydantic v1
            fields = getattr(DataChunk, "__fields__")

        def has_field(name: str) -> bool:
            return isinstance(fields, dict) and name in fields

        async def ensure_index(keys: List[tuple], name: str, unique: bool = False):
            if name not in existing_indexes:
                await self.collection.create_index(keys, name=name, unique=unique)

        # ---- فهارس مقترحة (عدّل الأسماء حسب مخططك الفعلي) ----

        # فهرس فريد على chunk_id إن وجد
        if has_field("chunk_id"):
            await ensure_index([("chunk_id", ASCENDING)], name="chunk_id_unique", unique=True)

        # فهرس على معرف المشروع (يبدو أنك تستخدم 'chunk_project_id' في الحذف)
        # لو عندك 'project_id' بدلاً من 'chunk_project_id' بدّل الاسم بالأسفل
        if has_field("chunk_project_id"):
            await ensure_index([("chunk_project_id", ASCENDING)], name="chunk_project_id_idx")

        # فهرس على document_id إن وجد
        if has_field("document_id"):
            await ensure_index([("document_id", ASCENDING)], name="document_id_idx")

        # فهرس مركّب (مشروع + مستند + ترتيب القطعة) إن وُجدت الحقول
        composite: List[tuple] = []
        if has_field("chunk_project_id") and has_field("document_id"):
            composite = [("chunk_project_id", ASCENDING), ("document_id", ASCENDING)]
            if has_field("chunk_index"):
                composite.append(("chunk_index", ASCENDING))
            await ensure_index(composite, name="proj_doc_chunk_idx")

        # فهرس زمني إن وُجد
        if has_field("created_at"):
            await ensure_index([("created_at", DESCENDING)], name="created_at_idx")

    # ---------- عمليات CRUD ----------

    def _dump(self, obj: DataChunk) -> Dict[str, Any]:
        """
        يدعم Pydantic v2 (model_dump) و v1 (dict)
        """
        if hasattr(obj, "model_dump"):
            return obj.model_dump(by_alias=True, exclude_unset=True)  # v2
        return obj.dict(by_alias=True, exclude_unset=True)            # v1

    async def create_chunk(self, chunk: DataChunk) -> DataChunk:
        result = await self.collection.insert_one(self._dump(chunk))
        # في مخططك تستخدم _id على الـ DataChunk
        setattr(chunk, "_id", result.inserted_id)
        return chunk

    async def get_chunk(self, chunk_id: str) -> Optional[DataChunk]:
        try:
            oid = ObjectId(chunk_id)
        except Exception:
            return None

        result = await self.collection.find_one({"_id": oid})
        if result is None:
            return None
        return DataChunk(**result)

    async def insert_many_chunks(self, chunks: List[DataChunk], batch_size: int = 100) -> int:
        """
        إدخال على دفعات لتقليل ضغط الشبكة
        """
        total = 0
        for i in range(0, len(chunks), batch_size):
            batch = chunks[i:i + batch_size]
            ops = [InsertOne(self._dump(ch)) for ch in batch]
            if ops:
                await self.collection.bulk_write(ops)
                total += len(ops)
        return total

    async def delete_chunks_by_project_id(self, project_id: ObjectId) -> int:
        """
        لاحظ أنك تستخدم الحقل 'chunk_project_id' في الاستعلام.
        لو الحقل عندك اسمه 'project_id' بدّله هنا وفي الفهارس بالأعلى.
        """
        result = await self.collection.delete_many({"chunk_project_id": project_id})
        return result.deleted_count
