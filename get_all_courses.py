import requests
import sys
from bs4 import BeautifulSoup

sys.stdout.reconfigure(encoding='utf-8')


url = "https://www.sanskritiias.com/courses"
r = requests.get(url, headers={"User-Agent": "Mozilla/5.0"})
html = r.text

soup = BeautifulSoup(html, 'html.parser')
for link in soup.find_all('a'):
    href = link.get('href', '')
    if 'prelims-mains-mentorship-program' in href:
        print("Link:", link)
        # Find the course-card parent
        parent = link.parent
        while parent:
            if 'course-card' in parent.get('class', []):
                print("Course Card HTML:")
                print(parent.prettify())
                break
            parent = parent.parent

