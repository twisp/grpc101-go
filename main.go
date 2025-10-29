package main

import (
	"context"
	"encoding/binary"
	"fmt"
	"math/big"
	"os"
	"sort"
	"time"

	corev1grpc "buf.build/gen/go/twisp/api/grpc/go/twisp/core/v1/corev1grpc"
	corev1 "buf.build/gen/go/twisp/api/protocolbuffers/go/twisp/core/v1"
	typev1 "buf.build/gen/go/twisp/api/protocolbuffers/go/twisp/type/v1"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	twispAccountHeader = "x-twisp-account-id"
	authHeader         = "Authorization"
)

var (
	journalID                 = mustUUID("822cb59f-ce51-4837-8391-2af3b7a5fc51")
	ernieAccountID            = mustUUID("1fd1dd3e-33fe-4ef5-9d58-676ef8d306b5")
	bertAccountID             = mustUUID("6c6affb0-5cf5-402b-8d84-01bfc1624a2c")
	assetsAccountID           = mustUUID("78551b96-9c34-46f9-8d5f-c86e4459fcd7")
	revenueAccountID          = mustUUID("ece5e752-5445-4f4e-8861-d09c5c417061")
	achCreditTranCodeID       = mustUUID("45f3f5da-034e-40c1-aaff-ab6d01bd446f")
	achDebitTranCodeID        = mustUUID("fab492ae-2fe4-4fcd-9bf7-cf06eb5f796b")
	bankTransferTranCodeID    = mustUUID("a0d9e35a-1df6-4f22-8e39-15c72e60b2d5")
	depositTransactionID      = mustUUID("42847c7f-1972-4448-91b7-652c378760f4")
	withdrawalTransactionID   = mustUUID("39d2288d-96f9-40c7-b587-e7e75df083fa")
	bankTransferTransactionID = mustUUID("9c328550-bba3-423b-a58a-b3f9786a80ae")
	customersAccountSetID     = mustUUID("a6ee5252-a8db-4fdc-960d-64970f3385ab")
)

type tutorialAction struct {
	title string
	run   func(*tutorialRunner) error
}

type tutorialRunner struct {
	stream                       corev1grpc.AnyService_AnyStreamClient
	accounts                     map[uuid.UUID]*corev1.Account
	accountBalances              map[uuid.UUID]*corev1.Balance
	accountEntries               map[uuid.UUID][]entryRecord
	entryOrder                   int
	customersAccountSetAccountID uuid.UUID
	customersNormalBalanceType   corev1.DebitOrCredit
}

type entryRecord struct {
	entry         *corev1.Entry
	transactionID uuid.UUID
	postedAt      time.Time
	order         int
}

func main() {
	conn, err := grpc.Dial("localhost:8081", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to dial Twisp core: %v\n", err)
		os.Exit(1)
	}
	defer conn.Close()

	ctx := metadata.AppendToOutgoingContext(
		context.Background(),
		twispAccountHeader, "000000000000",
		authHeader, "Bearer <a real token here if in cloud>",
	)
	streamCtx, cancel := context.WithDeadline(ctx, time.Now().Add(30*time.Second))
	defer cancel()

	anyClient := corev1grpc.NewAnyServiceClient(conn)
	stream, err := anyClient.AnyStream(streamCtx, grpc.WaitForReady(true))
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to open AnyStream: %v\n", err)
		os.Exit(1)
	}
	defer stream.CloseSend()

	runner := newTutorialRunner(stream)
	actions := []tutorialAction{
		{"001 Create General Ledger Journal", createJournal},
		{"002 Create Customer Accounts", createCustomerAccounts},
		{"003 Create Assets Account", createAssetsAccount},
		{"004 Check Initial Balances", checkAccountBalances},
		{"005 Create ACH Deposit/Withdrawal TranCodes", createAchTranCodes},
		{"006 Post ACH Deposit", postDeposit},
		{"007 Post ACH Withdrawal", postWithdrawal},
		{"008 Create Revenue Account", createRevenueAccount},
		{"009 Create Bank Transfer TranCode", createBankTransferTranCode},
		{"012 Post Bank Transfer", postBankTransfer},
		{"010 Create Customers Account Set", createCustomersAccountSet},
		{"011 Add Customers To Account Set", addCustomersToSet},
		{"013 Get Customers Balances", getCustomersBalances},
		{"014 Get Ernie Balance History (uses multiple stream interactions)", getErnieBalanceHistory},
	}

	for _, action := range actions {
		fmt.Printf("\n== %s ==\n", action.title)
		if err := action.run(runner); err != nil {
			fmt.Fprintf(os.Stderr, "error: %v\n", err)
			os.Exit(1)
		}
	}
}

func newTutorialRunner(stream corev1grpc.AnyService_AnyStreamClient) *tutorialRunner {
	return &tutorialRunner{
		stream:                     stream,
		accounts:                   make(map[uuid.UUID]*corev1.Account),
		accountBalances:            make(map[uuid.UUID]*corev1.Balance),
		accountEntries:             make(map[uuid.UUID][]entryRecord),
		customersNormalBalanceType: corev1.DebitOrCredit_DEBIT_OR_CREDIT_CREDIT,
	}
}

func createJournal(r *tutorialRunner) error {
	req := &corev1.AnyRequest{
		Operations: []*corev1.AnyRequestOperation{
			{BeginTransaction: &corev1.BeginTransactionRequest{}},
			{CreateJournal: &corev1.CreateJournalRequest{
				JournalId:   protoUUID(journalID),
				Name:        "General Ledger",
				Description: stringPtr("Primary journal for Zuzu."),
			}},
			{CommitTransaction: &corev1.CommitTransactionRequest{}},
		},
	}
	resp, err := r.send(req)
	if err != nil {
		return err
	}
	journal := resp.Operations[1].GetCreateJournal().GetJournal()
	if journal == nil {
		return fmt.Errorf("journal creation response missing journal")
	}
	fmt.Printf("Created journal %s (%s)\n", journal.GetName(), uuidFromProto(journal.GetJournalId()))
	return nil
}

func createCustomerAccounts(r *tutorialRunner) error {
	req := &corev1.AnyRequest{
		Operations: []*corev1.AnyRequestOperation{
			{BeginTransaction: &corev1.BeginTransactionRequest{}},
			{CreateAccount: &corev1.CreateAccountRequest{
				AccountId:         protoUUID(ernieAccountID),
				Name:              "Ernie Bishop - Checking",
				Code:              "ERNIE.CHECKING",
				Description:       stringPtr("Ernie's checking account"),
				NormalBalanceType: corev1.DebitOrCredit_DEBIT_OR_CREDIT_CREDIT,
			}},
			{CreateAccount: &corev1.CreateAccountRequest{
				AccountId:         protoUUID(bertAccountID),
				Name:              "Bert - Checking",
				Code:              "BERT.CHECKING",
				Description:       stringPtr("Bert's checking account"),
				NormalBalanceType: corev1.DebitOrCredit_DEBIT_OR_CREDIT_CREDIT,
			}},
			{CommitTransaction: &corev1.CommitTransactionRequest{}},
		},
	}
	resp, err := r.send(req)
	if err != nil {
		return err
	}
	for i, id := range []uuid.UUID{ernieAccountID, bertAccountID} {
		account := resp.Operations[1+i].GetCreateAccount().GetAccount()
		if account == nil {
			return fmt.Errorf("missing account in response index %d", i)
		}
		r.recordAccount(account)
		fmt.Printf("Created account %s (%s)\n", account.GetName(), id)
	}
	return nil
}

func createAssetsAccount(r *tutorialRunner) error {
	req := &corev1.AnyRequest{
		Operations: []*corev1.AnyRequestOperation{
			{BeginTransaction: &corev1.BeginTransactionRequest{}},
			{CreateAccount: &corev1.CreateAccountRequest{
				AccountId:         protoUUID(assetsAccountID),
				Name:              "Assets",
				Code:              "ASSET",
				Description:       stringPtr("Zuzu's assets (e.g. cash deposits)"),
				NormalBalanceType: corev1.DebitOrCredit_DEBIT_OR_CREDIT_DEBIT_UNSPECIFIED,
			}},
			{CommitTransaction: &corev1.CommitTransactionRequest{}},
		},
	}
	resp, err := r.send(req)
	if err != nil {
		return err
	}
	account := resp.Operations[1].GetCreateAccount().GetAccount()
	if account == nil {
		return fmt.Errorf("missing assets account in response")
	}
	r.recordAccount(account)
	fmt.Printf("Created assets account %s (%s)\n", account.GetName(), assetsAccountID)
	return nil
}

func checkAccountBalances(r *tutorialRunner) error {
	read := func(id uuid.UUID) *corev1.AnyRequestOperation {
		return &corev1.AnyRequestOperation{
			ReadBalance: &corev1.ReadBalanceRequest{
				JournalId: protoUUID(journalID),
				AccountId: protoUUID(id),
				Currency:  "USD",
			},
		}
	}
	req := &corev1.AnyRequest{
		Operations: []*corev1.AnyRequestOperation{
			{BeginTransaction: &corev1.BeginTransactionRequest{}},
			read(ernieAccountID),
			read(bertAccountID),
			read(assetsAccountID),
			{CommitTransaction: &corev1.CommitTransactionRequest{}},
		},
	}
	resp, err := r.send(req)
	if err != nil {
		return err
	}
	accounts := []uuid.UUID{ernieAccountID, bertAccountID, assetsAccountID}
	fmt.Println("Settled normal balances (USD):")
	for i, id := range accounts {
		balance := resp.Operations[i].GetReadBalance().GetBalance()
		r.recordBalance(id, balance)
		account := r.accounts[id]
		name := fmt.Sprintf("Account %s", id)
		if account != nil {
			name = account.GetName()
		}
		fmt.Printf("- %s: %s\n", name, r.normalBalanceString(id, balance, corev1.DebitOrCredit_DEBIT_OR_CREDIT_DEBIT_UNSPECIFIED))
	}
	return nil
}

func createAchTranCodes(r *tutorialRunner) error {
	depositDescription := "An ACH credit into a customer account."
	withdrawDescription := "An ACH debit into a customer account."
	req := &corev1.AnyRequest{
		Operations: []*corev1.AnyRequestOperation{
			{BeginTransaction: &corev1.BeginTransactionRequest{}},
			{CreateTranCode: &corev1.CreateTranCodeRequest{
				TranCodeId:  protoUUID(achCreditTranCodeID),
				Code:        "ACH_CREDIT",
				Description: &depositDescription,
				Params: []*corev1.TranCodeParam{
					{Name: "account", Type: typev1.Type_TYPE_UUID, Description: "Deposit account ID."},
					{Name: "amount", Type: typev1.Type_TYPE_DECIMAL, Description: "Amount with decimal, e.g. `1.23`."},
					{Name: "effective", Type: typev1.Type_TYPE_DATE, Description: "Effective date for transaction."},
				},
				Transaction: &corev1.TranCodeTransaction{
					JournalId: fmt.Sprintf("uuid('%s')", journalID),
					Effective: "params.effective",
				},
				Entries: []*corev1.TranCodeEntry{
					{
						AccountId: fmt.Sprintf("uuid('%s')", assetsAccountID),
						Units:     "params.amount",
						Currency:  "'USD'",
						EntryType: "'ACH_DR'",
						Direction: "DEBIT",
						Layer:     "SETTLED",
					},
					{
						AccountId: "params.account",
						Units:     "params.amount",
						Currency:  "'USD'",
						EntryType: "'ACH_CR'",
						Direction: "CREDIT",
						Layer:     "SETTLED",
					},
				},
			}},
			{CreateTranCode: &corev1.CreateTranCodeRequest{
				TranCodeId:  protoUUID(achDebitTranCodeID),
				Code:        "ACH_DEBIT",
				Description: &withdrawDescription,
				Params: []*corev1.TranCodeParam{
					{Name: "account", Type: typev1.Type_TYPE_UUID, Description: "Withdraw account ID."},
					{Name: "amount", Type: typev1.Type_TYPE_DECIMAL, Description: "Amount with decimal, e.g. `1.23`."},
					{Name: "effective", Type: typev1.Type_TYPE_DATE, Description: "Effective date for transaction."},
				},
				Transaction: &corev1.TranCodeTransaction{
					JournalId: fmt.Sprintf("uuid('%s')", journalID),
					Effective: "params.effective",
				},
				Entries: []*corev1.TranCodeEntry{
					{
						AccountId: fmt.Sprintf("uuid('%s')", assetsAccountID),
						Units:     "params.amount",
						Currency:  "'USD'",
						EntryType: "'ACH_CR'",
						Direction: "CREDIT",
						Layer:     "SETTLED",
					},
					{
						AccountId: "params.account",
						Units:     "params.amount",
						Currency:  "'USD'",
						EntryType: "'ACH_DR'",
						Direction: "DEBIT",
						Layer:     "SETTLED",
					},
				},
			}},
			{CommitTransaction: &corev1.CommitTransactionRequest{}},
		},
	}
	if _, err := r.send(req); err != nil {
		return err
	}
	fmt.Println("Created ACH_CREDIT and ACH_DEBIT tran codes.")
	return nil
}

func postDeposit(r *tutorialRunner) error {
	req := &corev1.AnyRequest{
		Operations: []*corev1.AnyRequestOperation{
			{BeginTransaction: &corev1.BeginTransactionRequest{}},
			{PostTransaction: &corev1.PostTransactionRequest{
				TransactionId: protoUUID(depositTransactionID),
				TranCode:      "ACH_CREDIT",
				Params: map[string]string{
					"account":   ernieAccountID.String(),
					"amount":    "9.53",
					"effective": "2022-09-21",
				},
			}},
			{CommitTransaction: &corev1.CommitTransactionRequest{}},
		},
	}
	resp, err := r.send(req)
	if err != nil {
		return err
	}
	tx := resp.Operations[1].GetPostTransaction()
	if tx == nil {
		return fmt.Errorf("deposit response missing transaction")
	}
	r.recordEntries(tx)
	fmt.Printf("Posted ACH_CREDIT deposit (transaction %s) amount 9.53 USD.\n", uuidFromProto(tx.GetTransaction().GetTransactionId()))
	return nil
}

func postWithdrawal(r *tutorialRunner) error {
	req := &corev1.AnyRequest{
		Operations: []*corev1.AnyRequestOperation{
			{BeginTransaction: &corev1.BeginTransactionRequest{}},
			{PostTransaction: &corev1.PostTransactionRequest{
				TransactionId: protoUUID(withdrawalTransactionID),
				TranCode:      "ACH_DEBIT",
				Params: map[string]string{
					"account":   ernieAccountID.String(),
					"amount":    "4.28",
					"effective": "2022-09-21",
				},
			}},
			{CommitTransaction: &corev1.CommitTransactionRequest{}},
		},
	}
	resp, err := r.send(req)
	if err != nil {
		return err
	}
	tx := resp.Operations[1].GetPostTransaction()
	if tx == nil {
		return fmt.Errorf("withdrawal response missing transaction")
	}
	r.recordEntries(tx)
	fmt.Printf("Posted ACH_DEBIT withdrawal (transaction %s) amount 4.28 USD.\n", uuidFromProto(tx.GetTransaction().GetTransactionId()))
	return nil
}

func createRevenueAccount(r *tutorialRunner) error {
	req := &corev1.AnyRequest{
		Operations: []*corev1.AnyRequestOperation{
			{BeginTransaction: &corev1.BeginTransactionRequest{}},
			{CreateAccount: &corev1.CreateAccountRequest{
				AccountId:         protoUUID(revenueAccountID),
				Name:              "Revenues",
				Code:              "REV",
				Description:       stringPtr("Company revenues (e.g. fees)"),
				NormalBalanceType: corev1.DebitOrCredit_DEBIT_OR_CREDIT_CREDIT,
			}},
			{CommitTransaction: &corev1.CommitTransactionRequest{}},
		},
	}
	resp, err := r.send(req)
	if err != nil {
		return err
	}
	account := resp.Operations[1].GetCreateAccount().GetAccount()
	if account == nil {
		return fmt.Errorf("revenue account missing in response")
	}
	r.recordAccount(account)
	fmt.Printf("Created revenue account %s (%s)\n", account.GetName(), revenueAccountID)
	return nil
}

func createBankTransferTranCode(r *tutorialRunner) error {
	description := "Transfer $ internally from one checking account to another. The sender is charged a 1% fee or $10, whichever is smaller."
	req := &corev1.AnyRequest{
		Operations: []*corev1.AnyRequestOperation{
			{BeginTransaction: &corev1.BeginTransactionRequest{}},
			{CreateTranCode: &corev1.CreateTranCodeRequest{
				TranCodeId:  protoUUID(bankTransferTranCodeID),
				Code:        "BANK_TRANSFER",
				Description: &description,
				Params: []*corev1.TranCodeParam{
					{Name: "fromAccount", Type: typev1.Type_TYPE_UUID, Description: "Sender's account ID."},
					{Name: "toAccount", Type: typev1.Type_TYPE_UUID, Description: "Receiver's account ID."},
					{Name: "amount", Type: typev1.Type_TYPE_DECIMAL, Description: "Amount with decimal, e.g. `1.23`."},
					{Name: "fee", Type: typev1.Type_TYPE_DECIMAL, Description: "Transfer fee as decimal percentage, e.g. `0.01` for 1%"},
					{Name: "effective", Type: typev1.Type_TYPE_DATE, Description: "Effective date for transaction."},
				},
				Transaction: &corev1.TranCodeTransaction{
					JournalId: fmt.Sprintf("uuid('%s')", journalID),
					Effective: "params.effective",
				},
				Entries: []*corev1.TranCodeEntry{
					{
						AccountId: "uuid(params.fromAccount)",
						Units:     "params.amount",
						Currency:  "'USD'",
						EntryType: "'TRANSFER_DR'",
						Direction: "DEBIT",
						Layer:     "SETTLED",
					},
					{
						AccountId: "uuid(params.toAccount)",
						Units:     "params.amount",
						Currency:  "'USD'",
						EntryType: "'TRANSFER_CR'",
						Direction: "CREDIT",
						Layer:     "SETTLED",
					},
					{
						AccountId: "uuid(params.fromAccount)",
						Units:     "decimal.Round(decimal.Mul(params.amount, params.fee), 'half_up', 2)",
						Currency:  "'USD'",
						EntryType: "'TRANSFER_FEE_DR'",
						Direction: "DEBIT",
						Layer:     "SETTLED",
					},
					{
						AccountId: fmt.Sprintf("uuid('%s')", revenueAccountID),
						Units:     "decimal.Round(decimal.Mul(params.amount, params.fee), 'half_up', 2)",
						Currency:  "'USD'",
						EntryType: "'TRANSFER_FEE_CR'",
						Direction: "CREDIT",
						Layer:     "SETTLED",
					},
				},
			}},
			{CommitTransaction: &corev1.CommitTransactionRequest{}},
		},
	}
	if _, err := r.send(req); err != nil {
		return err
	}
	fmt.Println("Created BANK_TRANSFER tran code.")
	return nil
}

func postBankTransfer(r *tutorialRunner) error {
	req := &corev1.AnyRequest{
		Operations: []*corev1.AnyRequestOperation{
			{BeginTransaction: &corev1.BeginTransactionRequest{}},
			{PostTransaction: &corev1.PostTransactionRequest{
				TransactionId: protoUUID(bankTransferTransactionID),
				TranCode:      "BANK_TRANSFER",
				Params: map[string]string{
					"fromAccount": ernieAccountID.String(),
					"toAccount":   bertAccountID.String(),
					"amount":      "2.25",
					"fee":         "0.02",
					"effective":   "2022-09-10",
				},
			}},
			{CommitTransaction: &corev1.CommitTransactionRequest{}},
		},
	}
	resp, err := r.send(req)
	if err != nil {
		return err
	}
	tx := resp.Operations[1].GetPostTransaction()
	if tx == nil {
		return fmt.Errorf("bank transfer response missing transaction")
	}
	r.recordEntries(tx)
	fmt.Printf("Posted BANK_TRANSFER (transaction %s) amount 2.25 USD with fee 0.05 USD.\n", uuidFromProto(tx.GetTransaction().GetTransactionId()))
	return nil
}

func createCustomersAccountSet(r *tutorialRunner) error {
	req := &corev1.AnyRequest{
		Operations: []*corev1.AnyRequestOperation{
			{BeginTransaction: &corev1.BeginTransactionRequest{}},
			{CreateAccountSet: &corev1.CreateAccountSetRequest{
				AccountSetId:      protoUUID(customersAccountSetID),
				JournalId:         protoUUID(journalID),
				Name:              "Customers",
				Description:       stringPtr("All customer's accounts"),
				NormalBalanceType: corev1.DebitOrCredit_DEBIT_OR_CREDIT_CREDIT,
			}},
			{CommitTransaction: &corev1.CommitTransactionRequest{}},
		},
	}
	resp, err := r.send(req)
	if err != nil {
		return err
	}
	accountSet := resp.Operations[1].GetCreateAccountSet().GetAccountSet()
	if accountSet == nil {
		return fmt.Errorf("account set missing in response")
	}
	r.customersAccountSetAccountID = uuidFromProto(accountSet.GetAccountId())
	fmt.Printf("Created account set %s (%s)\n", accountSet.GetName(), customersAccountSetID)
	return nil
}

func addCustomersToSet(r *tutorialRunner) error {
	filter := func(accountID uuid.UUID) *corev1.AnyRequestOperation {
		return &corev1.AnyRequestOperation{
			AddAccountSetMember: &corev1.AddAccountSetMemberRequest{
				AccountSetId: protoUUID(customersAccountSetID),
				MemberType:   corev1.AccountSetMemberType_ACCOUNT_SET_MEMBER_TYPE_ACCOUNT_UNSPECIFIED,
				MemberId:     protoUUID(accountID),
			},
		}
	}
	req := &corev1.AnyRequest{
		Operations: []*corev1.AnyRequestOperation{
			{BeginTransaction: &corev1.BeginTransactionRequest{}},
			filter(ernieAccountID),
			filter(bertAccountID),
			{CommitTransaction: &corev1.CommitTransactionRequest{}},
		},
	}
	if _, err := r.send(req); err != nil {
		return err
	}
	fmt.Println("Added Ernie and Bert accounts to Customers account set.")
	return nil
}

func getCustomersBalances(r *tutorialRunner) error {
	listMembersReq := &corev1.AnyRequest{
		Operations: []*corev1.AnyRequestOperation{
			{BeginTransaction: &corev1.BeginTransactionRequest{}},
			{ReadAccountSet: &corev1.ReadAccountSetRequest{
				AccountSetId: protoUUID(customersAccountSetID),
				JournalId:    protoUUID(journalID),
			}},
			{ListAccountSetMembers: &corev1.ListAccountSetMembersRequest{
				Index:  corev1.ListAccountSetMembersRequest_INDEX_MEMBER_ID,
				Paging: &corev1.Paginate{First: 10},
				Where: &corev1.ListAccountSetMembersRequest_Filters{
					AccountSetId: &corev1.FilterValue{
						Value: &corev1.FilterValue_Eq{Eq: customersAccountSetID.String()},
					},
				},
			}},
			{ReadBalance: &corev1.ReadBalanceRequest{
				JournalId: protoUUID(journalID),
				AccountId: protoUUID(r.customersAccountSetAccountID),
				Currency:  "USD",
			}},
			{ReadBalance: &corev1.ReadBalanceRequest{
				JournalId: protoUUID(journalID),
				AccountId: protoUUID(ernieAccountID),
				Currency:  "USD",
			}},
			{ReadBalance: &corev1.ReadBalanceRequest{
				JournalId: protoUUID(journalID),
				AccountId: protoUUID(bertAccountID),
				Currency:  "USD",
			}},
			{CommitTransaction: &corev1.CommitTransactionRequest{}},
		},
	}
	resp, err := r.send(listMembersReq)
	if err != nil {
		return err
	}

	accountSet := resp.Operations[1].GetReadAccountSet().GetAccountSet()
	if accountSet == nil {
		return fmt.Errorf("account set not returned")
	}

	fmt.Printf("Account set %s members:\n", accountSet.GetName())
	memberResponse := resp.Operations[2].GetListAccountSetMembers()
	for _, edge := range memberResponse.GetEdges() {
		member := edge.GetNode()
		if member == nil {
			continue
		}
		memberID := uuidFromProto(member.GetMemberId())
		account := r.accounts[memberID]
		name := fmt.Sprintf("Account %s", memberID)
		if account != nil {
			name = account.GetName()
		}
		fmt.Printf("- %s (%s)\n", name, memberID)
	}

	aggregateBalance := resp.Operations[3].GetReadBalance().GetBalance()
	memberBalances := []*corev1.Balance{
		resp.Operations[3].GetReadBalance().GetBalance(),
		resp.Operations[4].GetReadBalance().GetBalance(),
	}
	r.recordBalance(r.customersAccountSetAccountID, aggregateBalance)
	r.recordBalance(ernieAccountID, memberBalances[0])
	r.recordBalance(bertAccountID, memberBalances[1])

	fmt.Printf("Customers account set balance (normal credit): %s USD\n",
		r.normalBalanceString(r.customersAccountSetAccountID, aggregateBalance, r.customersNormalBalanceType))
	fmt.Printf("Ernie balance: %s USD\n", r.normalBalanceString(ernieAccountID, memberBalances[0], corev1.DebitOrCredit_DEBIT_OR_CREDIT_CREDIT))
	fmt.Printf("Bert balance: %s USD\n", r.normalBalanceString(bertAccountID, memberBalances[1], corev1.DebitOrCredit_DEBIT_OR_CREDIT_CREDIT))
	return nil
}

func getErnieBalanceHistory(r *tutorialRunner) error {
	readReq := &corev1.AnyRequest{
		Operations: []*corev1.AnyRequestOperation{
			{BeginTransaction: &corev1.BeginTransactionRequest{}},
			{ReadAccount: &corev1.ReadAccountRequest{AccountId: protoUUID(ernieAccountID)}},
			{ReadBalance: &corev1.ReadBalanceRequest{
				JournalId: protoUUID(journalID),
				AccountId: protoUUID(ernieAccountID),
				Currency:  "USD",
			}},
		},
	}
	readResp, err := r.send(readReq)
	if err != nil {
		return err
	}
	account := readResp.Operations[1].GetReadAccount().GetAccount()
	var accountName string
	if account != nil {
		r.recordAccount(account)
		accountName = account.GetName()
	} else {
		accountName = fmt.Sprintf("Account %s", ernieAccountID)
	}
	balanceResp := readResp.Operations[2].GetReadBalance()
	currentBalance := balanceResp.GetBalance()
	r.recordBalance(ernieAccountID, currentBalance)

	fmt.Printf("Current settled balance for %s: %s USD\n", accountName, r.normalBalanceString(ernieAccountID, currentBalance, corev1.DebitOrCredit_DEBIT_OR_CREDIT_CREDIT))

	recordInfo := balanceResp.GetRecordInfo()
	if recordInfo == nil {
		return fmt.Errorf("balance read response missing record info")
	}

	historyReq := &corev1.AnyRequest{
		Operations: []*corev1.AnyRequestOperation{
			{ListBalanceHistory: &corev1.ListBalanceHistoryRequest{
				Paging: &corev1.Paginate{First: 10},
				Sort:   corev1.SortOrder_SORT_ORDER_DESC.Enum(),
				RecordInfo: &corev1.RecordInfo{
					RecordId: recordInfo.GetRecordId(),
					Version:  recordInfo.GetVersion(),
				},
			}},
			{CommitTransaction: &corev1.CommitTransactionRequest{}},
		},
	}
	historyResp, err := r.send(historyReq)
	if err != nil {
		return err
	}

	fmt.Println("Recent balance versions:")
	for _, edge := range historyResp.Operations[0].GetListBalanceHistory().GetEdges() {
		recordInfo := edge.GetRecordInfo()
		bal := edge.GetNode()
		if recordInfo == nil || bal == nil {
			continue
		}
		fmt.Printf("- v%d -> %s USD\n", recordInfo.GetVersion(), r.normalBalanceString(ernieAccountID, bal, corev1.DebitOrCredit_DEBIT_OR_CREDIT_CREDIT))
	}

	fmt.Println("Recent account entries:")
	records := append([]entryRecord(nil), r.accountEntries[ernieAccountID]...)
	sort.Slice(records, func(i, j int) bool {
		if records[i].postedAt.Equal(records[j].postedAt) {
			return records[i].order > records[j].order
		}
		return records[i].postedAt.After(records[j].postedAt)
	})
	if len(records) > 10 {
		records = records[:10]
	}
	for _, rec := range records {
		entry := rec.entry
		fmt.Printf("- %s %-16s %s USD (tx %s)\n",
			directionString(entry.GetDirection()),
			entry.GetEntryType(),
			formatMoney(entry.GetAmount()),
			rec.transactionID,
		)
	}
	return nil
}

func (r *tutorialRunner) send(req *corev1.AnyRequest) (*corev1.AnyResponse, error) {
	if err := r.stream.Send(req); err != nil {
		return nil, err
	}
	return r.stream.Recv()
}

func (r *tutorialRunner) recordAccount(account *corev1.Account) {
	if account == nil {
		return
	}
	id := uuidFromProto(account.GetAccountId())
	r.accounts[id] = proto.Clone(account).(*corev1.Account)
}

func (r *tutorialRunner) recordBalance(accountID uuid.UUID, balance *corev1.Balance) {
	if balance == nil {
		return
	}
	r.accountBalances[accountID] = cloneBalance(balance)
}

func (r *tutorialRunner) recordEntries(resp *corev1.PostTransactionResponse) {
	if resp == nil {
		return
	}
	var txID uuid.UUID
	if resp.GetTransaction() != nil {
		txID = uuidFromProto(resp.GetTransaction().GetTransactionId())
	}

	for _, entry := range resp.GetEntries() {
		if entry == nil {
			continue
		}
		accountID := uuidFromProto(entry.GetAccountId())
		cloned := proto.Clone(entry).(*corev1.Entry)
		rec := entryRecord{
			entry:         cloned,
			transactionID: txID,
			order:         r.entryOrder,
			postedAt:      coalesceTime(entry.GetCommitted(), entry.GetCreated()),
		}
		r.entryOrder++
		r.accountEntries[accountID] = append(r.accountEntries[accountID], rec)
	}
}

func (r *tutorialRunner) normalBalanceString(accountID uuid.UUID, balance *corev1.Balance, fallback corev1.DebitOrCredit) string {
	if balance == nil {
		return "0.00"
	}
	normal := fallback
	if account, ok := r.accounts[accountID]; ok && account != nil {
		normal = account.GetNormalBalanceType()
	}
	return formatNormalBalance(normal, balance)
}

func formatNormalBalance(normal corev1.DebitOrCredit, balance *corev1.Balance) string {
	if balance == nil {
		return "0.00"
	}
	settled := balance.GetSettled()
	if settled == nil {
		return "0.00"
	}
	dr := moneyToRat(settled.GetDrBalance())
	cr := moneyToRat(settled.GetCrBalance())

	value := new(big.Rat)
	if normal == corev1.DebitOrCredit_DEBIT_OR_CREDIT_CREDIT {
		value.Sub(cr, dr)
	} else {
		value.Sub(dr, cr)
	}
	exp := inferExponent(balance)
	return value.FloatString(exp)
}

func inferExponent(balance *corev1.Balance) int {
	if balance == nil {
		return fractionalDigits(nil)
	}
	settled := balance.GetSettled()
	if settled == nil {
		return fractionalDigits(nil)
	}
	candidates := []*typev1.Money{
		settled.GetDrBalance(),
		settled.GetCrBalance(),
	}
	for _, m := range candidates {
		if m == nil {
			continue
		}
		return fractionalDigits(m)
	}
	return fractionalDigits(nil)
}

func moneyToRat(m *typev1.Money) *big.Rat {
	if m == nil {
		return big.NewRat(0, 1)
	}
	coeffBytes := m.GetCoefficient()
	if len(coeffBytes) == 0 {
		return big.NewRat(0, 1)
	}
	coeff := new(big.Int).SetBytes(coeffBytes)
	if m.GetNegative() {
		coeff.Neg(coeff)
	}

	exp := int(m.GetExponent())
	if exp < 0 {
		denom := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(-exp)), nil)
		return new(big.Rat).SetFrac(coeff, denom)
	}
	if exp > 0 {
		mult := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(exp)), nil)
		coeff.Mul(coeff, mult)
	}
	return new(big.Rat).SetInt(coeff)
}

func formatMoney(m *typev1.Money) string {
	if m == nil {
		return "0.00"
	}
	return moneyToRat(m).FloatString(fractionalDigits(m))
}

func fractionalDigits(m *typev1.Money) int {
	const defaultDigits = 2
	if m == nil {
		return defaultDigits
	}
	exp := int(m.GetExponent())
	if exp < 0 {
		return -exp
	}
	return defaultDigits
}

func coalesceTime(ts ...*timestamppb.Timestamp) time.Time {
	for _, t := range ts {
		if t != nil {
			return t.AsTime()
		}
	}
	return time.Time{}
}

func cloneBalance(b *corev1.Balance) *corev1.Balance {
	if b == nil {
		return nil
	}
	return proto.Clone(b).(*corev1.Balance)
}

func directionString(dir corev1.DebitOrCredit) string {
	if dir == corev1.DebitOrCredit_DEBIT_OR_CREDIT_CREDIT {
		return "CREDIT"
	}
	return "DEBIT"
}

func mustUUID(id string) uuid.UUID {
	parsed, err := uuid.Parse(id)
	if err != nil {
		panic(err)
	}
	return parsed
}

func protoUUID(id uuid.UUID) *typev1.UUID {
	return &typev1.UUID{
		Hi: binary.BigEndian.Uint64(id[0:8]),
		Lo: binary.BigEndian.Uint64(id[8:16]),
	}
}

func uuidFromProto(id *typev1.UUID) uuid.UUID {
	if id == nil {
		return uuid.Nil
	}
	var raw [16]byte
	binary.BigEndian.PutUint64(raw[0:8], id.GetHi())
	binary.BigEndian.PutUint64(raw[8:16], id.GetLo())
	parsed, err := uuid.FromBytes(raw[:])
	if err != nil {
		return uuid.Nil
	}
	return parsed
}

func stringPtr(s string) *string {
	return &s
}
