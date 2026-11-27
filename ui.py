import tkinter as tk
from queue import Empty
from tkinter import filedialog, messagebox

import customtkinter as ctk

from repository import normalize_post_url


class AutoPosterApp(ctk.CTk):
    def __init__(self, repository, telegram_service, settings, log_queue) -> None:
        super().__init__()
        self.repository = repository
        self.telegram_service = telegram_service
        self.settings = settings
        self.log_queue = log_queue

        self.selected_ad_id: int | None = None
        self.selected_target_id: int | None = None
        self.target_ids_for_ads: list[int] = []
        self.target_ids_for_tab: list[int] = []
        self.ad_ids: list[int] = []
        self.occupied_ad_ids: list[int] = []
        self._context_menu_target = None

        self.title("TG Poster — окно")
        self.geometry("1280x820")
        ctk.set_appearance_mode("dark")
        ctk.set_default_color_theme("green")

        self.status_var = tk.StringVar(value="Запуск...")
        self._setup_text_actions()
        self._build_layout()
        self.refresh_targets()
        self.refresh_ads()
        self.refresh_logs()
        self._poll_status()
        self._poll_logs()

    def _setup_text_actions(self) -> None:
        self._context_menu = tk.Menu(self, tearoff=0)
        self._context_menu.add_command(label="Вырезать", command=lambda: self._text_action("cut"))
        self._context_menu.add_command(label="Копировать", command=lambda: self._text_action("copy"))
        self._context_menu.add_command(label="Вставить", command=lambda: self._text_action("paste"))
        self._context_menu.add_separator()
        self._context_menu.add_command(label="Выделить все", command=lambda: self._text_action("select_all"))

        self.bind_all("<Control-c>", lambda event: self._handle_text_shortcut("copy"))
        self.bind_all("<Control-C>", lambda event: self._handle_text_shortcut("copy"))
        self.bind_all("<Control-x>", lambda event: self._handle_text_shortcut("cut"))
        self.bind_all("<Control-X>", lambda event: self._handle_text_shortcut("cut"))
        self.bind_all("<Control-v>", lambda event: self._handle_text_shortcut("paste"))
        self.bind_all("<Control-V>", lambda event: self._handle_text_shortcut("paste"))
        self.bind_all("<Control-a>", lambda event: self._handle_text_shortcut("select_all"))
        self.bind_all("<Control-A>", lambda event: self._handle_text_shortcut("select_all"))
        self.bind_all("<Control-KeyPress>", self._handle_layout_independent_shortcut, add="+")
        self.bind_all("<Button-3>", self._show_context_menu, add="+")

    def _handle_text_shortcut(self, action: str) -> str | None:
        widget = self.focus_get()
        if not self._is_text_widget(widget):
            return None

        self._apply_text_action(widget, action)
        return "break"

    def _show_context_menu(self, event) -> str | None:
        widget = event.widget
        if not self._is_text_widget(widget):
            return None

        self._context_menu_target = widget
        self._context_menu.tk_popup(event.x_root, event.y_root)
        return "break"

    def _text_action(self, action: str) -> None:
        widget = self._context_menu_target or self.focus_get()
        if not self._is_text_widget(widget):
            return
        self._apply_text_action(widget, action)

    def _apply_text_action(self, widget, action: str) -> None:
        actions = {
            "copy": "<<Copy>>",
            "cut": "<<Cut>>",
            "paste": "<<Paste>>",
            "select_all": "<<SelectAll>>",
        }
        virtual_event = actions.get(action)
        if virtual_event:
            widget.event_generate(virtual_event)

    def _handle_layout_independent_shortcut(self, event) -> str | None:
        widget = self.focus_get()
        if not self._is_text_widget(widget):
            return None

        action_by_keycode = {
            65: "select_all",
            67: "copy",
            86: "paste",
            88: "cut",
        }
        action = action_by_keycode.get(event.keycode)
        if not action:
            return None

        self._apply_text_action(widget, action)
        return "break"

    def _is_text_widget(self, widget) -> bool:
        if widget is None:
            return False

        class_name = widget.winfo_class()
        return class_name in {"Entry", "Text", "CTkEntry", "CTkTextbox"}

    def _build_layout(self) -> None:
        self.grid_columnconfigure(0, weight=1)
        self.grid_rowconfigure(2, weight=1)

        header = ctk.CTkFrame(self, corner_radius=0)
        header.grid(row=0, column=0, sticky="ew", padx=16, pady=(16, 8))
        header.grid_columnconfigure(1, weight=1)

        ctk.CTkLabel(
            header,
            text="Telegram Автопостер",
            font=ctk.CTkFont(size=24, weight="bold"),
        ).grid(row=0, column=0, sticky="w", padx=16, pady=16)

        ctk.CTkLabel(
            header,
            textvariable=self.status_var,
            font=ctk.CTkFont(size=14),
        ).grid(row=0, column=1, sticky="e", padx=16, pady=16)

        self.login_hint_var = tk.StringVar(value="")
        self.login_frame = ctk.CTkFrame(self)
        self.login_frame.grid(row=1, column=0, sticky="ew", padx=16, pady=(0, 8))
        self.login_frame.grid_columnconfigure(1, weight=1)
        ctk.CTkLabel(
            self.login_frame,
            text="Вход в Telegram",
            font=ctk.CTkFont(size=18, weight="bold"),
        ).grid(row=0, column=0, columnspan=2, sticky="w", padx=12, pady=(12, 4))
        ctk.CTkLabel(
            self.login_frame,
            textvariable=self.login_hint_var,
            justify="left",
            wraplength=720,
        ).grid(row=1, column=0, columnspan=2, sticky="w", padx=12, pady=(0, 8))
        self.qr_canvas = tk.Canvas(self.login_frame, width=240, height=240, bg="white", highlightthickness=0)
        self.qr_canvas.grid(row=2, column=0, padx=12, pady=(0, 12))
        code_box = ctk.CTkFrame(self.login_frame, fg_color="transparent")
        code_box.grid(row=2, column=1, sticky="nw", padx=12, pady=(0, 12))
        ctk.CTkLabel(code_box, text="Код из чата «Telegram»").grid(row=0, column=0, sticky="w")
        self.login_code_entry = ctk.CTkEntry(code_box, width=220)
        self.login_code_entry.grid(row=1, column=0, sticky="w", pady=(4, 8))
        ctk.CTkButton(code_box, text="Войти по коду", command=self._submit_login_code).grid(
            row=2, column=0, sticky="w"
        )
        ctk.CTkButton(
            code_box,
            text="Запросить код в чат",
            command=self.telegram_service.request_login_code,
            fg_color="#3a3a3a",
        ).grid(row=3, column=0, sticky="w", pady=(8, 0))
        self.login_frame.grid_remove()

        self.tabs = ctk.CTkTabview(self)
        self.tabs.grid(row=2, column=0, sticky="nsew", padx=16, pady=(0, 16))
        self.tabs.add("Объявления")
        self.tabs.add("Цели")
        self.tabs.add("Логи")
        self.tabs.add("Справка")

        self._build_ads_tab()
        self._build_targets_tab()
        self._build_logs_tab()
        self._build_help_tab()

    def _build_ads_tab(self) -> None:
        tab = self.tabs.tab("Объявления")
        tab.grid_columnconfigure(1, weight=1)
        tab.grid_rowconfigure(0, weight=1)

        left = ctk.CTkFrame(tab)
        left.grid(row=0, column=0, sticky="nsw", padx=(0, 12), pady=12)
        left.grid_rowconfigure(1, weight=1)

        ctk.CTkLabel(left, text="Объявления", font=ctk.CTkFont(size=18, weight="bold")).grid(
            row=0, column=0, sticky="w", padx=12, pady=(12, 8)
        )

        self.ads_listbox = tk.Listbox(left, width=36, height=12, exportselection=False)
        self.ads_listbox.grid(row=1, column=0, sticky="nsew", padx=12, pady=8)
        self.ads_listbox.bind("<<ListboxSelect>>", self.on_ad_selected)

        ctk.CTkButton(left, text="Новое объявление", command=self.new_ad).grid(
            row=2, column=0, sticky="ew", padx=12, pady=(8, 6)
        )
        ctk.CTkButton(left, text="Удалить объявление", command=self.delete_ad, fg_color="#8b1e1e").grid(
            row=3, column=0, sticky="ew", padx=12, pady=(0, 8)
        )
        ctk.CTkLabel(left, text="Занятое время", font=ctk.CTkFont(size=16, weight="bold")).grid(
            row=4, column=0, sticky="w", padx=12, pady=(8, 4)
        )
        self.occupied_listbox = tk.Listbox(left, width=36, height=10, exportselection=False)
        self.occupied_listbox.grid(row=5, column=0, sticky="nsew", padx=12, pady=(0, 12))
        self.occupied_listbox.bind("<<ListboxSelect>>", self.on_occupied_selected)
        left.grid_rowconfigure(5, weight=1)

        right = ctk.CTkScrollableFrame(tab)
        right.grid(row=0, column=1, sticky="nsew", pady=12)
        right.grid_columnconfigure(1, weight=1)

        row = 0
        ctk.CTkLabel(right, text="Заголовок").grid(row=row, column=0, sticky="w", padx=12, pady=8)
        self.ad_title_entry = ctk.CTkEntry(right)
        self.ad_title_entry.grid(row=row, column=1, sticky="ew", padx=12, pady=8)

        row += 1
        ctk.CTkLabel(right, text="Текст").grid(row=row, column=0, sticky="nw", padx=12, pady=8)
        self.ad_text_box = ctk.CTkTextbox(right, height=180)
        self.ad_text_box.grid(row=row, column=1, sticky="ew", padx=12, pady=8)

        row += 1
        ctk.CTkLabel(right, text="Ссылка на пост").grid(row=row, column=0, sticky="w", padx=12, pady=8)
        self.ad_post_url_entry = ctk.CTkEntry(right, placeholder_text="https://t.me/group/123")
        self.ad_post_url_entry.grid(row=row, column=1, sticky="ew", padx=12, pady=8)

        row += 1
        ctk.CTkLabel(right, text="Текст ссылки").grid(row=row, column=0, sticky="w", padx=12, pady=8)
        link_text_row = ctk.CTkFrame(right, fg_color="transparent")
        link_text_row.grid(row=row, column=1, sticky="ew", padx=12, pady=8)
        link_text_row.grid_columnconfigure(0, weight=1)
        self.ad_link_text_entry = ctk.CTkEntry(link_text_row, placeholder_text="Продам ссд")
        self.ad_link_text_entry.grid(row=0, column=0, sticky="ew", padx=(0, 8))
        ctk.CTkButton(link_text_row, text="Взять выделенное", command=self.take_link_text).grid(
            row=0, column=1, sticky="e"
        )

        row += 1
        ctk.CTkLabel(right, text="Время публикации").grid(row=row, column=0, sticky="w", padx=12, pady=8)
        self.ad_times_entry = ctk.CTkEntry(right, placeholder_text="09:00, 14:00, 20:00")
        self.ad_times_entry.grid(row=row, column=1, sticky="ew", padx=12, pady=8)

        row += 1
        ctk.CTkLabel(right, text="Интервал в днях").grid(
            row=row, column=0, sticky="w", padx=12, pady=8
        )
        self.ad_interval_entry = ctk.CTkEntry(right)
        self.ad_interval_entry.insert(0, "1")
        self.ad_interval_entry.grid(row=row, column=1, sticky="ew", padx=12, pady=8)

        row += 1
        self.ad_active_var = tk.BooleanVar(value=True)
        ctk.CTkCheckBox(right, text="Объявление активно", variable=self.ad_active_var).grid(
            row=row, column=1, sticky="w", padx=12, pady=8
        )

        row += 1
        ctk.CTkLabel(right, text="Медиафайлы").grid(row=row, column=0, sticky="nw", padx=12, pady=8)
        media_frame = ctk.CTkFrame(right)
        media_frame.grid(row=row, column=1, sticky="ew", padx=12, pady=8)
        media_frame.grid_columnconfigure(0, weight=1)

        self.ad_media_box = ctk.CTkTextbox(media_frame, height=120)
        self.ad_media_box.grid(row=0, column=0, sticky="ew", padx=12, pady=(12, 8))

        ctk.CTkButton(media_frame, text="Добавить медиа", command=self.add_media_files).grid(
            row=1, column=0, sticky="w", padx=12, pady=(0, 12)
        )

        row += 1
        ctk.CTkLabel(right, text="Чаты для публикации").grid(
            row=row, column=0, sticky="nw", padx=12, pady=8
        )
        self.ad_target_listbox = tk.Listbox(
            right,
            selectmode=tk.MULTIPLE,
            height=10,
            exportselection=False,
        )
        self.ad_target_listbox.grid(row=row, column=1, sticky="ew", padx=12, pady=8)

        row += 1
        buttons = ctk.CTkFrame(right)
        buttons.grid(row=row, column=1, sticky="ew", padx=12, pady=16)
        for column in range(3):
            buttons.grid_columnconfigure(column, weight=1)

        ctk.CTkButton(buttons, text="Сохранить", command=self.save_ad).grid(
            row=0, column=0, sticky="ew", padx=6, pady=12
        )
        ctk.CTkButton(buttons, text="Опубликовать сейчас", command=self.publish_now).grid(
            row=0, column=1, sticky="ew", padx=6, pady=12
        )
        ctk.CTkButton(buttons, text="Перезагрузить расписание", command=self.reload_scheduler).grid(
            row=0, column=2, sticky="ew", padx=6, pady=12
        )
        self.copy_ad_button = ctk.CTkButton(buttons, text="Скопировать", command=self.copy_ad)
        self._set_copy_button_visible(False)

    def _build_targets_tab(self) -> None:
        tab = self.tabs.tab("Цели")
        tab.grid_columnconfigure(1, weight=1)
        tab.grid_rowconfigure(0, weight=1)

        left = ctk.CTkFrame(tab)
        left.grid(row=0, column=0, sticky="nsw", padx=(0, 12), pady=12)
        left.grid_rowconfigure(1, weight=1)

        ctk.CTkLabel(left, text="Цели", font=ctk.CTkFont(size=18, weight="bold")).grid(
            row=0, column=0, sticky="w", padx=12, pady=(12, 8)
        )

        self.targets_listbox = tk.Listbox(left, width=36, height=24, exportselection=False)
        self.targets_listbox.grid(row=1, column=0, sticky="nsew", padx=12, pady=8)
        self.targets_listbox.bind("<<ListboxSelect>>", self.on_target_selected)

        ctk.CTkButton(left, text="Новая цель", command=self.new_target).grid(
            row=2, column=0, sticky="ew", padx=12, pady=(8, 6)
        )
        ctk.CTkButton(
            left,
            text="Удалить цель",
            command=self.delete_target,
            fg_color="#8b1e1e",
        ).grid(row=3, column=0, sticky="ew", padx=12, pady=(0, 12))

        right = ctk.CTkFrame(tab)
        right.grid(row=0, column=1, sticky="nsew", pady=12)
        right.grid_columnconfigure(1, weight=1)

        ctk.CTkLabel(right, text="Название").grid(row=0, column=0, sticky="w", padx=12, pady=12)
        self.target_name_entry = ctk.CTkEntry(right)
        self.target_name_entry.grid(row=0, column=1, sticky="ew", padx=12, pady=12)

        ctk.CTkLabel(right, text="Чат / ссылка").grid(row=1, column=0, sticky="w", padx=12, pady=12)
        self.target_chat_ref_entry = ctk.CTkEntry(right, placeholder_text="@channel или https://t.me/...")
        self.target_chat_ref_entry.grid(row=1, column=1, sticky="ew", padx=12, pady=12)

        self.target_active_var = tk.BooleanVar(value=True)
        ctk.CTkCheckBox(right, text="Цель активна", variable=self.target_active_var).grid(
            row=2, column=1, sticky="w", padx=12, pady=12
        )

        ctk.CTkButton(right, text="Сохранить цель", command=self.save_target).grid(
            row=3, column=1, sticky="w", padx=12, pady=12
        )

    def _build_logs_tab(self) -> None:
        tab = self.tabs.tab("Логи")
        tab.grid_columnconfigure(0, weight=1)
        tab.grid_rowconfigure(0, weight=1)

        self.logs_box = ctk.CTkTextbox(tab)
        self.logs_box.grid(row=0, column=0, sticky="nsew", padx=12, pady=12)
        self.logs_box.configure(state="disabled")

        ctk.CTkButton(tab, text="Обновить логи", command=self.refresh_logs).grid(
            row=1, column=0, sticky="e", padx=12, pady=(0, 12)
        )

    def _build_help_tab(self) -> None:
        tab = self.tabs.tab("Справка")
        tab.grid_columnconfigure(0, weight=1)
        tab.grid_rowconfigure(1, weight=1)

        ctk.CTkLabel(
            tab,
            text="Справка",
            font=ctk.CTkFont(size=18, weight="bold"),
        ).grid(row=0, column=0, sticky="w", padx=12, pady=(12, 4))

        help_box = ctk.CTkTextbox(tab, wrap="word")
        help_box.grid(row=1, column=0, sticky="nsew", padx=12, pady=(4, 12))
        help_box.insert("1.0", self._help_text())
        help_box.configure(state="disabled")

    def _help_text(self) -> str:
        return """Как перенести приложение на другой ПК и как подключить другой Telegram-аккаунт.

1. Что нужно рядом с tg_poster.exe
Положите exe в отдельную папку и добавьте рядом:
  • .env — настройки Telegram (TG_API_ID, TG_API_HASH, TG_PHONE)
  • media/ — создастся сама; сюда складываются медиафайлы
  • database.db — создастся сама; база объявлений и каналов
  • my_account.session — появляется после первой успешной авторизации

Этот exe — оконная версия: Telegram и расписание уже внутри.
Не запускайте одновременно второй tg_poster.exe или start_worker.bat
с тем же файлом my_account.session.

2. Перенос на другой ПК
  1) Скопируйте на новый ПК папку с tg_poster.exe.
  2) Создайте новый .env (или скопируйте и отредактируйте). Минимум:
     TG_API_ID, TG_API_HASH, TG_PHONE
  3) Если нужен ТОТ ЖЕ Telegram-аккаунт — скопируйте ещё
     my_account.session (и my_account.session-journal, если есть).
  4) Если нужен ДРУГОЙ пользователь — session НЕ копируйте.
     На новом ПК он создастся после входа.
  5) Запустите tg_poster.exe — откроется окно приложения.
  6) Пока exe закрыт, автопостинг не работает.

Не копируйте чужой .env и session на чужой компьютер, если не хотите
делиться аккаунтом. api_id / api_hash можно получить на https://my.telegram.org

3. Другой пользователь Telegram
Да, можно. Аккаунт = номер в .env + файл my_account.session.

  1) Полностью закройте приложение (все окна tg_poster.exe / python / worker).
  2) Удалите my_account.session и при наличии my_account.session-journal.
  3) В .env укажите новый TG_PHONE (и TG_PASSWORD, если есть 2FA).
  4) Запустите приложение заново.
  5) При первом входе Telegram запросит код. После входа сессия сохранится.

Публикации идут от имени вошедшего аккаунта. У него должно быть право
писать в выбранные каналы/группы.
Два экземпляра с одним my_account.session запускать нельзя.

4. Пример .env
TG_API_ID=12345678
TG_API_HASH=your_api_hash
TG_PHONE=+77001234567
TG_PASSWORD=

5. Частые проблемы
  • «Сессия занята» / database is locked — уже запущен другой экземпляр
    с тем же session. Закройте его.
  • Статус не «Telegram подключен» — проверьте .env и номер телефона.
    Для первого входа по коду удобнее один раз запустить worker_main.py
    из консоли.
  • Объявления не публикуются — окно exe должно быть запущено;
    не закрывайте процесс.
  • Веб-версия (Vue, мониторинг) — отдельно через start.bat в браузере.
"""

    def refresh_ads(self) -> None:
        ads = self.repository.list_ads()
        self.ad_ids = [row["id"] for row in ads]

        self.ads_listbox.delete(0, tk.END)
        for row in ads:
            active_mark = "ВКЛ" if row["is_active"] else "ВЫКЛ"
            label = (
                f"[{active_mark}] {row['title']} | каждые {row['interval_days']} дн. | "
                f"{row['schedule_count']} врем. | {row['target_count']} целей"
            )
            self.ads_listbox.insert(tk.END, label)

        self.occupied_ad_ids = []
        self.occupied_listbox.delete(0, tk.END)
        for slot in self.repository.list_occupied_times():
            self.occupied_ad_ids.append(slot["ad_id"])
            state = "" if slot["is_active"] else " · выкл"
            shared = " · совпадает" if slot["shared"] else ""
            self.occupied_listbox.insert(
                tk.END,
                f"{slot['time']}  {slot['title']}{state}{shared}",
            )
            if not slot["is_active"]:
                self.occupied_listbox.itemconfig(tk.END, foreground="#8a8a8a")

    def on_occupied_selected(self, _event=None) -> None:
        selection = self.occupied_listbox.curselection()
        if not selection:
            return

        ad_id = self.occupied_ad_ids[selection[0]]
        if ad_id not in self.ad_ids:
            return

        index = self.ad_ids.index(ad_id)
        self.ads_listbox.selection_clear(0, tk.END)
        self.ads_listbox.selection_set(index)
        self.ads_listbox.see(index)
        self.on_ad_selected()

    def refresh_targets(self) -> None:
        targets = self.repository.list_targets()
        self.target_ids_for_tab = [row["id"] for row in targets]
        self.target_ids_for_ads = [row["id"] for row in targets]

        self.targets_listbox.delete(0, tk.END)
        self.ad_target_listbox.delete(0, tk.END)

        for row in targets:
            active_mark = "ВКЛ" if row["is_active"] else "ВЫКЛ"
            target_label = f"[{active_mark}] {row['name']} -> {row['chat_ref']}"
            self.targets_listbox.insert(tk.END, target_label)
            self.ad_target_listbox.insert(tk.END, target_label)

    def refresh_logs(self) -> None:
        rows = list(reversed(self.repository.list_publish_logs()))
        lines = []
        for row in rows:
            target = row["target_name"] or row["target_chat_ref"] or "неизвестная цель"
            lines.append(
                f"{row['published_at']} | {row['status']} | {row['ad_title']} | {target} | {row['message']}"
            )

        self.logs_box.configure(state="normal")
        self.logs_box.delete("1.0", tk.END)
        self.logs_box.insert("1.0", "\n".join(lines))
        self.logs_box.configure(state="disabled")

    def on_ad_selected(self, _event=None) -> None:
        selection = self.ads_listbox.curselection()
        if not selection:
            return

        self.selected_ad_id = self.ad_ids[selection[0]]
        ad = self.repository.get_ad(self.selected_ad_id)
        if not ad:
            return

        self._apply_ad_to_form(ad)
        self._set_copy_button_visible(True)

    def _apply_ad_to_form(self, ad: dict) -> None:
        self.ad_title_entry.delete(0, tk.END)
        self.ad_title_entry.insert(0, ad["title"])

        self.ad_text_box.delete("1.0", tk.END)
        self.ad_text_box.insert("1.0", ad["text"])

        self.ad_post_url_entry.delete(0, tk.END)
        self.ad_post_url_entry.insert(0, ad.get("post_url") or "")
        self.ad_link_text_entry.delete(0, tk.END)
        self.ad_link_text_entry.insert(0, ad.get("link_text") or "")

        self.ad_times_entry.delete(0, tk.END)
        self.ad_times_entry.insert(0, ", ".join(ad["times"]))

        self.ad_interval_entry.delete(0, tk.END)
        self.ad_interval_entry.insert(0, str(ad["interval_days"]))

        self.ad_active_var.set(ad["is_active"])

        self.ad_media_box.delete("1.0", tk.END)
        self.ad_media_box.insert("1.0", "\n".join(ad["media_paths"]))

        self.ad_target_listbox.selection_clear(0, tk.END)
        for index, target_id in enumerate(self.target_ids_for_ads):
            if target_id in ad["target_ids"]:
                self.ad_target_listbox.selection_set(index)

    def _set_copy_button_visible(self, visible: bool) -> None:
        if visible:
            self.copy_ad_button.grid(row=1, column=0, columnspan=3, sticky="ew", padx=6, pady=(0, 12))
        else:
            self.copy_ad_button.grid_remove()

    def on_target_selected(self, _event=None) -> None:
        selection = self.targets_listbox.curselection()
        if not selection:
            return

        self.selected_target_id = self.target_ids_for_tab[selection[0]]
        target = self.repository.get_target(self.selected_target_id)
        if not target:
            return

        self.target_name_entry.delete(0, tk.END)
        self.target_name_entry.insert(0, target["name"])

        self.target_chat_ref_entry.delete(0, tk.END)
        self.target_chat_ref_entry.insert(0, target["chat_ref"])

        self.target_active_var.set(bool(target["is_active"]))

    def take_link_text(self) -> None:
        try:
            selected = self.ad_text_box.get("sel.first", "sel.last").strip()
        except tk.TclError:
            selected = ""
        if not selected:
            messagebox.showinfo("Ссылка", "Сначала выделите в тексте слова, которые должны быть ссылкой.")
            return
        self.ad_link_text_entry.delete(0, tk.END)
        self.ad_link_text_entry.insert(0, selected)

    def add_media_files(self) -> None:
        filenames = filedialog.askopenfilenames(
            title="Выберите изображения",
            filetypes=[("Изображения", "*.jpg *.jpeg *.png *.webp *.gif"), ("Все файлы", "*.*")],
        )
        if not filenames:
            return

        existing = self._get_text_lines(self.ad_media_box)
        merged = existing + [name for name in filenames if name not in existing]
        self.ad_media_box.delete("1.0", tk.END)
        self.ad_media_box.insert("1.0", "\n".join(merged))

    def copy_ad(self) -> None:
        if self.selected_ad_id is None:
            messagebox.showinfo("Копия", "Сначала выберите объявление.")
            return

        ad = self.repository.get_ad(self.selected_ad_id)
        if not ad:
            messagebox.showerror("Копия", "Объявление не найдено.")
            return

        self.ads_listbox.selection_clear(0, tk.END)
        self.occupied_listbox.selection_clear(0, tk.END)
        self.selected_ad_id = None
        self._apply_ad_to_form(ad)
        self._set_copy_button_visible(False)
        messagebox.showinfo(
            "Копия",
            "Открыта копия объявления. В базу она не записана, пока не нажмёте «Сохранить».",
        )

    def new_ad(self) -> None:
        self.selected_ad_id = None
        self._set_copy_button_visible(False)
        self.ad_title_entry.delete(0, tk.END)
        self.ad_text_box.delete("1.0", tk.END)
        self.ad_post_url_entry.delete(0, tk.END)
        self.ad_link_text_entry.delete(0, tk.END)
        self.ad_times_entry.delete(0, tk.END)
        self.ad_interval_entry.delete(0, tk.END)
        self.ad_interval_entry.insert(0, "1")
        self.ad_media_box.delete("1.0", tk.END)
        self.ad_target_listbox.selection_clear(0, tk.END)
        self.ad_active_var.set(True)
        self.ads_listbox.selection_clear(0, tk.END)

    def save_ad(self) -> None:
        title = self.ad_title_entry.get().strip()
        text = self.ad_text_box.get("1.0", tk.END).strip()
        times = [item.strip() for item in self.ad_times_entry.get().split(",") if item.strip()]
        interval_text = self.ad_interval_entry.get().strip()
        media_sources = self._get_text_lines(self.ad_media_box)
        target_ids = [
            self.target_ids_for_ads[index] for index in self.ad_target_listbox.curselection()
        ]

        if not title:
            messagebox.showerror("Проверка", "Введите заголовок.")
            return
        if not text:
            messagebox.showerror("Проверка", "Введите текст.")
            return
        try:
            post_url = normalize_post_url(self.ad_post_url_entry.get())
        except ValueError as exc:
            messagebox.showerror("Проверка", str(exc))
            return
        link_text = self.ad_link_text_entry.get().strip()
        if post_url and not link_text:
            messagebox.showerror("Проверка", "Выделите фрагмент текста, который будет ссылкой.")
            return
        if link_text and not post_url:
            messagebox.showerror("Проверка", "Укажите ссылку на пост.")
            return
        if link_text and link_text not in text:
            messagebox.showerror("Проверка", "Фрагмент ссылки не найден в тексте объявления.")
            return
        if not times:
            messagebox.showerror("Проверка", "Добавьте хотя бы одно время публикации.")
            return
        if not target_ids:
            messagebox.showerror("Проверка", "Выберите хотя бы один чат.")
            return

        try:
            interval_days = int(interval_text)
            if interval_days < 1:
                raise ValueError
        except ValueError:
            messagebox.showerror("Проверка", "Интервал в днях должен быть положительным целым числом.")
            return

        try:
            times = self._normalize_times(times)
        except ValueError as exc:
            messagebox.showerror("Проверка", str(exc))
            return

        try:
            ad_id = self.repository.save_ad(
                self.selected_ad_id,
                title,
                text,
                interval_days,
                self.ad_active_var.get(),
                media_sources,
                target_ids,
                times,
                post_url,
                link_text,
            )
        except Exception as exc:
            messagebox.showerror("Ошибка сохранения", str(exc))
            return

        self.selected_ad_id = ad_id
        self._set_copy_button_visible(True)
        self.refresh_ads()
        self.refresh_logs()
        self.telegram_service.refresh_scheduler()
        messagebox.showinfo("Сохранено", "Объявление сохранено, расписание обновлено.")

    def delete_ad(self) -> None:
        if self.selected_ad_id is None:
            messagebox.showerror("Удаление", "Сначала выберите объявление.")
            return
        if not messagebox.askyesno("Удаление", "Удалить выбранное объявление?"):
            return

        self.repository.delete_ad(self.selected_ad_id)
        self.telegram_service.refresh_scheduler()
        self.new_ad()
        self.refresh_ads()
        self.refresh_logs()

    def publish_now(self) -> None:
        if self.selected_ad_id is None:
            messagebox.showerror("Публикация", "Сначала выберите объявление.")
            return

        try:
            self.telegram_service.publish_now(self.selected_ad_id)
            messagebox.showinfo("Публикация", "Ручная публикация поставлена в очередь.")
        except Exception as exc:
            messagebox.showerror("Ошибка публикации", str(exc))

    def reload_scheduler(self) -> None:
        self.telegram_service.refresh_scheduler()
        messagebox.showinfo("Расписание", "Запрошено обновление расписания.")

    def new_target(self) -> None:
        self.selected_target_id = None
        self.target_name_entry.delete(0, tk.END)
        self.target_chat_ref_entry.delete(0, tk.END)
        self.target_active_var.set(True)
        self.targets_listbox.selection_clear(0, tk.END)

    def save_target(self) -> None:
        name = self.target_name_entry.get().strip()
        chat_ref = self.target_chat_ref_entry.get().strip()
        if not name or not chat_ref:
            messagebox.showerror("Проверка", "Введите название и чат/ссылку.")
            return

        try:
            self.selected_target_id = self.repository.save_target(
                self.selected_target_id,
                name,
                chat_ref,
                None,
                "",
                self.target_active_var.get(),
            )
        except Exception as exc:
            messagebox.showerror("Ошибка сохранения", str(exc))
            return

        self.refresh_targets()
        self.refresh_ads()
        self.telegram_service.refresh_scheduler()
        messagebox.showinfo("Сохранено", "Цель сохранена.")

    def delete_target(self) -> None:
        if self.selected_target_id is None:
            messagebox.showerror("Удаление", "Сначала выберите цель.")
            return
        if not messagebox.askyesno("Удаление", "Удалить выбранную цель?"):
            return

        self.repository.delete_target(self.selected_target_id)
        self.new_target()
        self.refresh_targets()
        self.refresh_ads()
        self.telegram_service.refresh_scheduler()

    def _poll_status(self) -> None:
        self.telegram_service.present_auth_prompt(self)
        self._sync_login_panel()
        self.status_var.set(self.telegram_service.get_status())
        self.after(1000, self._poll_status)

    def _sync_login_panel(self) -> None:
        info = self.telegram_service.get_login_info()
        if info.get("authorized") or not (info.get("hint") or info.get("qr_matrix")):
            self.login_frame.grid_remove()
            return

        self.login_frame.grid()
        self.login_hint_var.set(info.get("hint") or "")
        self._render_qr(info.get("qr_matrix"))

    def _render_qr(self, matrix) -> None:
        self.qr_canvas.delete("all")
        if not matrix:
            return

        scale = 6
        size = len(matrix) * scale
        self.qr_canvas.configure(width=size, height=size)
        for y, row in enumerate(matrix):
            for x, cell in enumerate(row):
                if cell:
                    self.qr_canvas.create_rectangle(
                        x * scale,
                        y * scale,
                        (x + 1) * scale,
                        (y + 1) * scale,
                        fill="black",
                        outline="black",
                    )

    def _submit_login_code(self) -> None:
        code = self.login_code_entry.get().strip()
        if not code:
            return
        self.telegram_service.submit_login_code(code)
        self.login_code_entry.delete(0, tk.END)

    def _poll_logs(self) -> None:
        updated = False
        while True:
            try:
                self.log_queue.get_nowait()
                updated = True
            except Empty:
                break

        if updated:
            self.refresh_logs()

        self.after(2000, self._poll_logs)

    def _get_text_lines(self, textbox: ctk.CTkTextbox) -> list[str]:
        return [line.strip() for line in textbox.get("1.0", tk.END).splitlines() if line.strip()]

    def _normalize_times(self, raw_times: list[str]) -> list[str]:
        normalized: list[str] = []
        for raw_time in raw_times:
            parts = raw_time.split(":", maxsplit=1)
            if len(parts) != 2:
                raise ValueError(f"Неверный формат времени: {raw_time}")

            try:
                hour = int(parts[0])
                minute = int(parts[1])
            except ValueError as exc:
                raise ValueError(f"Неверный формат времени: {raw_time}") from exc

            if not (0 <= hour <= 23 and 0 <= minute <= 59):
                raise ValueError(f"Недопустимое значение времени: {raw_time}")

            normalized.append(f"{hour:02d}:{minute:02d}")

        return sorted(set(normalized))
