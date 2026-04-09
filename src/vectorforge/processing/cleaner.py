import re
from bs4 import BeautifulSoup

class TextCleaner:
    @staticmethod
    def clean_text(raw_text: str) -> str:
        """
        Removes HTML tags, extra whitespace, and standardizes newlines.
        """
        if not raw_text:
            return ""
        
        # Remove HTML
        soup = BeautifulSoup(raw_text, "html.parser")
        text = soup.get_text(separator=" ")
        
        # Standardize whitespace but keep paragraph integrity
        text = re.sub(r'[\r\n]+', '\n\n', text)
        text = re.sub(r'[ \t]+', ' ', text)
        text = text.strip()
        
        return text
