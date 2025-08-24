from typing import List, Tuple
from pymongo import ASCENDING
from .BaseDataModel import BaseDataModel
from .db_schemes import Project
from .enums.DataBaseEnum import DataBaseEnum


class ProjectModel(BaseDataModel):
    def __init__(self, db_client: object):
        """
        db_client: عادةً AsyncIOMotorDatabase (وليس الـ client نفسه)
        """
        super().__init__(db_client=db_client)
        self.collection = self.db_client[DataBaseEnum.COLLECTION_PROJECT_NAME.value]

    @classmethod
    async def create_instance(cls, db_client: object):
        """
        ينشئ instance ويضمن تهيئة المجموعة والفهارس مرة واحدة.
        """
        instance = cls(db_client)
        await instance.init_collection()
        return instance

    async def init_collection(self):
        """
        ينشئ المجموعة والفهارس الأساسية إذا لم تكن موجودة.
        أزلنا الاعتماد على Project.get_indexes() لأنه غير موجود في Pydantic model.
        """
        coll_name = DataBaseEnum.COLLECTION_PROJECT_NAME.value

        # تأكد من وجود المجموعة
        all_collections = await self.db_client.list_collection_names()
        if coll_name not in all_collections:
            # مجرد لمس المجموعة عبر الفهرس/الإدخال سيُنشئها عند أول عملية
            self.collection = self.db_client[coll_name]
        else:
            self.collection = self.db_client[coll_name]

        # أنشئ الفهارس المطلوبة هنا مباشرةً
        # فهرس فريد على project_id (عدّل أو أضف فهارس أخرى عند الحاجة)
        existing_indexes = await self.collection.index_information()
        if "project_id_unique" not in existing_indexes:
            await self.collection.create_index(
                [("project_id", ASCENDING)],
                name="project_id_unique",
                unique=True
            )

    async def create_project(self, project: Project) -> Project:
        result = await self.collection.insert_one(
            project.model_dump(by_alias=True, exclude_unset=True)
        )
        project.id = result.inserted_id
        return project

    async def get_project_or_create_one(self, project_id: str) -> Project:
        record = await self.collection.find_one({"project_id": project_id})
        if record is None:
            project = Project(project_id=project_id)
            project = await self.create_project(project=project)
            return project
        return Project(**record)

    async def get_all_projects(self, page: int = 1, page_size: int = 10) -> Tuple[List[Project], int]:
        total_documents = await self.collection.count_documents({})
        # حساب عدد الصفحات بطريقة آمنة
        total_pages = (total_documents + page_size - 1) // page_size if page_size > 0 else 1

        cursor = (
            self.collection
            .find({})
            .skip(max(0, (page - 1) * page_size))
            .limit(page_size)
        )

        projects: List[Project] = []
        async for document in cursor:
            projects.append(Project(**document))

        return projects, total_pages
