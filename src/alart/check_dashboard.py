from dataclasses import dataclass
import datetime as dt
from typing import List, Set
import pytz
import polars as pl
import wandb

from src.uploader.artifact_handler import ArtifactHandler
from src.utils.config import CONFIG

DATA_CHECK_DAYS = 3

@dataclass
class CompanySchedule:
    company: str
    start_date: dt.date

@dataclass
class UpdateError:
    title: str
    text: str

class Config:
    def __init__(self):
        self.data = CONFIG
        self.LOCAL_TZ = pytz.timezone("Asia/Tokyo")
        self.TARGET_DATE = dt.datetime.now(self.LOCAL_TZ).date()
        self.TARGET_DATE_STR = self.TARGET_DATE.strftime("%Y-%m-%d")

class DashboardChecker:
    def __init__(self, config: Config):
        self.config = config
        self.api = wandb.Api()

    def check_dashboard(self) -> None:
        """ダッシュボードの健全性をチェックする"""
        companies = self.get_in_progress_companies()
        errors = []

        if not companies:
            errors.append(UpdateError(title="No active companies", text="There are no companies currently active."))
        else:
            runs = self.get_runs()
            errors = self.check_runs(companies, runs)
            errors.extend(self.check_recent_data(companies, ArtifactHandler.read_dataset()))

        self.send_alert(errors)

    def get_company_schedule(self) -> List[CompanySchedule]:
        """企業名と開始日を取得する"""
        return [
            CompanySchedule(
                company=company.company,
                start_date=min(dt.datetime.strptime(s.date, "%Y-%m-%d").date() for s in company.schedule)
            )
            for company in self.config.data.companies
        ]

    def get_in_progress_companies(self) -> Set[str]:
        """進行中の企業を取得する"""
        today = self.config.TARGET_DATE
        companies = set()
        
        for company in self.config.data.companies:
            start_date = min(dt.datetime.strptime(s['date'], "%Y-%m-%d").date() for s in company.schedule)
            end_date = max(dt.datetime.strptime(s['date'], "%Y-%m-%d").date() for s in company.schedule)
            
            # 開始日以降かつ終了日の前日まで進行中とみなす
            if start_date <= today < end_date:
                companies.add(company.company)
        
        # 進行中の企業がある場合のみ "overall" を追加
        if companies:
            companies.add("overall")
        return companies

    def get_runs(self) -> object:
        """runを取得する"""
        project_path = f"{self.config.data.dashboard.entity}/{self.config.data.dashboard.project}"
        return self.api.runs(path=project_path)

    def check_runs(self, companies: Set[str], runs: object) -> List[UpdateError]:
        """runをチェックし、エラーがあれば返す"""
        errors = []
        companies_found = []
        tag_for_latest = self.config.data.dashboard.tag_for_latest

        for run in runs:
            if tag_for_latest in run.tags:
                another_tags = [r for r in run.tags if r != tag_for_latest]
                self.check_tags(another_tags, run.tags, companies_found, errors)
                self.check_target_date(run.name, errors)

        self.check_companies(companies, companies_found, errors)
        return errors

    def check_tags(self, another_tags: List[str], all_tags: List[str], companies_found: List[str], errors: List[UpdateError]) -> None:
        if len(another_tags) != 1:
            errors.append(UpdateError(title="Error of number of tags", text=str(all_tags)))
        else:
            companies_found.append(another_tags[0])

    def check_target_date(self, run_name: str, errors: List[UpdateError]) -> None:
        target_date_str_found = run_name.split("_")[-1]
        if target_date_str_found != self.config.TARGET_DATE_STR:
            errors.append(UpdateError(title="Error of target date", text=f"{self.config.TARGET_DATE_STR}, {run_name}"))

    def check_companies(self, companies: Set[str], companies_found: List[str], errors: List[UpdateError]) -> None:
        if len(companies) != len(companies_found):
            errors.append(UpdateError(title="Error of number of latest runs", text=""))
        if companies != set(companies_found):
            errors.append(UpdateError(title="Error of companies", text=str(companies_found)))

    def check_recent_data(self, companies: Set[str], all_runs_df: pl.DataFrame) -> List[UpdateError]:
        """直近のデータが無い、またはGPU使用率がずっと0の企業を報告する"""
        if all_runs_df.is_empty():
            return [UpdateError(title="Error of dataset", text="The dataset is empty or could not be read.")]

        first_date = self.config.TARGET_DATE - dt.timedelta(days=DATA_CHECK_DAYS - 1)
        period = f"{first_date} - {self.config.TARGET_DATE}"
        recent_df = all_runs_df.filter(pl.col("date").is_between(first_date, self.config.TARGET_DATE))
        errors = []
        for schedule in self.get_company_schedule():
            # 開始したばかりの企業は、確認する日数分のデータがまだ揃っていない
            if schedule.company not in companies or schedule.start_date > first_date:
                continue
            company_df = recent_df.filter(pl.col("company_name") == schedule.company)
            if company_df.is_empty():
                errors.append(UpdateError(title="No recent data", text=f"{schedule.company}, {period}"))
            elif not (company_df["average_gpu_utilization"].fill_null(0) > 0).any():
                errors.append(UpdateError(title="GPU utilization is 0 or missing", text=f"{schedule.company}, {period}"))
        return errors

    def send_alert(self, errors: List[UpdateError]) -> None:
        """wandbでアラートを送信する"""
        with wandb.init(
            entity=self.config.data.dashboard.entity,
            project=self.config.data.dashboard.project,
            name="Health Alert",
        ) as run:
            alert_title = "Dashboard health check"
            if errors:
                msg = "\n".join(f"{error.title}: {error.text}" for error in errors)
            else:
                msg = "No errors found. All active companies are reporting as expected."
            
            print(msg)
            wandb.alert(title=alert_title, text=msg)

if __name__ == "__main__":
    config = Config()
    checker = DashboardChecker(config)
    checker.check_dashboard()
