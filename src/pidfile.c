/* יצירה ונעילה של קובץ PID למניעת הפעלה מקבילה של מופעי KVD. */
#include <stdio.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <sys/file.h>
#include <stdlib.h>
#include <errno.h>


/* יוצרת קובץ PID, נועלת אותו וכותבת אליו את מזהה התהליך הנוכחי. */
int create_pidfile(void){
    int fd = open("/tmp/kvd.pid", O_WRONLY | O_CREAT, 0640);
    if(fd == -1){
        perror("open");
        return -1;
    }
// קובץ PID המשמש למניעת הפעלה של מספר מופעי kvd במקביל.
// התהליך שמחזיק בנעילה הבלעדית הוא המופע הפעיל.
//הפונקציה מבקשת מהקרנל לנעול את הקובץ והנעילה מתבצעת בצורה אטומית
    if(flock(fd, LOCK_EX | LOCK_NB) == -1){
        perror("flock");
        close(fd);
        return -1;
    }
    //מחיקת התוכן הישן שבקובץ
    if (ftruncate(fd, 0) == -1) {
        perror("ftruncate");
        close(fd);
        return -1;
    }
    //הכנסת הPID של השרת לקובץ
    pid_t pid = getpid();
    char pid_str[32];
    //המרת המספר לטקסט
    int len = snprintf(pid_str, 32, "%d\n", pid);
    if (len < 0 || (size_t)len >= sizeof(pid_str)) {
        fprintf(stderr, "snprintf failed or buffer too small\n");
        close(fd);
        return -1;
    }
    //כתיבת הPID לקובץ
    size_t total_written = 0;
    while(total_written < (size_t)len) {
        ssize_t n = write(fd, pid_str + total_written, (size_t)len - total_written);
        if (n == -1) {
            if (errno == EINTR)
                continue;
            perror("write");
            close(fd);
            return -1;
        }

        if (n == 0) {
            fprintf(stderr, "write returned 0\n");
            close(fd);
            return -1;
        }

        total_written += (size_t)n;
    }
    //החזרת הFD כדי שבסיום השרת נוכל לסגור אותו 
    return fd;
}

// הבעיה: שלא ירוצו במקביל שני שרתים
// הם עלולים 
// ליצור תהליכים כפולים 
// להאזין לאותם התהליכים 
// לנהל אותם משאבים 
// לכתוב לאותם קבצי נתונים

// פתרון שלנו
// קובץ שמכיל את הPID של התהליך 
// ומנגנון נעילה של מערכת ההפעלה שימנע מתהליך אחר לקבל את הקובץ הזה
// תהליך שינסה לקבל ולא יצליח יסגר.

// פתרונות נוספים:
// 1
// לבדוק אם קיים קובץ pid
// לקרוא את המספר שכתוב בו ולבדוק האם יש תהליך כזה ברקע ואם לא אז להפוך לשרת
// בעיה:
// יכול להיות מצב ששניים יבדקו יחד ושניהם יהפכו לשרתים

// 2
// לגרום לשרת ליצור סוקט בנתיב קבוע
// ואם כבר קיים כזה סוקט פעיל כל שרת אחר יכשל
// יתרון 
// מאפשר תקשורת לשרת כבר

// חסרון 
// אחרי קריסה הוא עשוי להשיאר במערכת
// מוסיף מורכבות

// 3
// SYSTEMD
// בלינוקס מודרני יש מנגנון שיכול לנהל את השירות
// של שרת יחיד ולהפעיל לעצור
// למנוע פעולות כפולות 
// לאתחל במקרה של קריסה
 
// משהו שפחות מתאים לצורך למידה עצמאית של מנגנונין

// 4 
// MUTEX בתוך SHARED MEMORY
// ידרוש ממנו ליצור מרחב זיכרון משותף
// בעייתי אן תהליך מת כשהוא החזיק את המיוטקס

