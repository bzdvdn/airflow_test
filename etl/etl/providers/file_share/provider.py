import os


DATA_FOLDER = "/opt/mock_data/files/"


# MOCK fileShare provider
class FileShareProvider:
    def __init__(
        self,
        user_uid: str,
    ) -> None:
        self.user_uid = user_uid

    def get_users_files(self) -> list:
        entries = os.listdir(DATA_FOLDER)
        user_files = []
        for entry in entries:
            full_path = os.path.join(DATA_FOLDER, entry)
            if os.path.isfile(full_path):  # Check if it's a file
                if self.user_uid in entry:
                    user_files.append(full_path)
        return user_files
